import discord
from discord.ext import commands, tasks
from discord import app_commands
import datetime
from flask import Flask, jsonify
from threading import Thread
import asyncio
import logging
import os
import time
import aiohttp
from dotenv import load_dotenv

# 讀取環境變數
load_dotenv() 
TOKEN = os.getenv('TOKEN')

# 使用 logging 即時輸出，避免 print 的緩衝讓 Render 暫時看不到紀錄。
# 時間統一採 UTC，尾端的 Z 代表 UTC；台灣時間需加 8 小時。
logger = logging.getLogger('mice')
logger.setLevel(logging.INFO)
log_handler = logging.StreamHandler()
log_formatter = logging.Formatter(
    '%(asctime)sZ %(levelname)s %(name)s: %(message)s',
    datefmt='%Y-%m-%dT%H:%M:%S',
)
log_formatter.converter = time.gmtime
log_handler.setFormatter(log_formatter)
logger.addHandler(log_handler)
logger.propagate = False

# --- Flask Keep-Alive 區塊 ---
app = Flask('')

@app.route('/')
def home():
    return "Bot is alive!"


@app.route('/readyz')
def readiness():
    # 外部排程應檢查這個路徑，而不是只確認首頁有回應。
    # is_ready() 只讀取 discord.py 的就緒旗標，不會發送 Discord 訊息。
    # 啟動中或斷線時回傳 503，讓監測端等待冷啟動／重連後再重試。
    # 這是「就緒」檢查，不宜直接作為短暫斷線就重啟的依據。
    ready = bot.is_ready() and not bot.is_closed()
    status_code = 200 if ready else 503
    response = jsonify(
        status='ready' if ready else 'not_ready',
        discord_connected=ready,
    )
    response.headers['Cache-Control'] = 'no-store'
    logger.info('就緒檢查 http_status=%s discord_connected=%s', status_code, ready)
    return response, status_code


def run():
    # Render 必須綁定到環境變數中的 PORT
    port = int(os.environ.get("PORT", 10000))
    logger.info('啟動 HTTP 服務 port=%s', port)
    app.run(host='0.0.0.0', port=port)

def keep_alive():
    # HTTP 執行緒不應在 bot 主程序結束後獨自存活。
    t = Thread(target=run, daemon=True)
    t.start()

# --- 機器人主程式類別 ---
class MyBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.members = True
        super().__init__(command_prefix="$", intents=intents)

    async def setup_hook(self):
        # 啟動自動 Ping 任務
        self.auto_ping.start()
        # 同步 Slash 指令
        await self.tree.sync()
        logger.info('啟動流程：Slash 指令已同步')

    # 每 5 分鐘自 ping；只有程式運行時才有效。
    # Render 休眠後此排程也會停止，仍需外部排程負責重新喚醒。
    @tasks.loop(minutes=5)
    async def auto_ping(self):
        # Render 提供服務網址；本機未設定時沿用目前的公開網址。
        base_url = os.getenv('RENDER_EXTERNAL_URL') or 'https://new-discord-mice-bot.onrender.com'
        url = base_url.rstrip('/') + '/readyz'
        # 自 ping 時程式已在運行，30 秒上限可避免單次請求長時間卡住。
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            # 每輪最多 3 次（原始請求 + 2 次重試），同一輪依序執行。
            for attempt in range(1, 4):
                started = time.monotonic()
                try:
                    async with session.get(url) as response:
                        elapsed = time.monotonic() - started
                        if response.status == 200:
                            payload = await response.json()
                            if (isinstance(payload, dict)
                                    and payload.get('status') == 'ready'
                                    and payload.get('discord_connected') is True):
                                logger.info('自 ping 成功 attempt=%s http_status=200 elapsed=%.2fs', attempt, time.monotonic() - started)
                            else:
                                logger.warning('自 ping 回應不符合就緒格式 attempt=%s http_status=200', attempt)
                            return
                        logger.warning('自 ping 失敗 attempt=%s http_status=%s elapsed=%.2fs', attempt, response.status, elapsed)
                        # 僅重試請求逾時及伺服器端暫時性錯誤。
                        # 403 驗證頁、404 設定錯誤、429 限流等留待下一輪，避免密集請求。
                        if response.status != 408 and not 500 <= response.status < 600:
                            return
                except (aiohttp.ContentTypeError, ValueError):
                    logger.exception('自 ping 回應不是預期 JSON attempt=%s', attempt)
                    return
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    logger.exception('自 ping 網路請求失敗 attempt=%s elapsed=%.2fs', attempt, time.monotonic() - started)
                # 離開 response context 後再等待，確保釋放連線；不阻塞 Discord 事件迴圈。
                if attempt < 3:
                    logger.info('自 ping 將於 30 秒後重試 next_attempt=%s', attempt + 1)
                    await asyncio.sleep(30)
            logger.warning('自 ping 本輪 3 次皆失敗，等待下一輪排程')

    @auto_ping.error
    async def on_auto_ping_error(self, error):
        # 未預期例外可能終止排程，必須留下明確紀錄以供追查。
        logger.error('自 ping 排程因未預期例外停止',
                     exc_info=(type(error), error, error.__traceback__))

    @auto_ping.before_loop
    async def before_ping(self):
        await self.wait_until_ready()

# 實體化機器人
bot = MyBot()

# --- 指令與事件 ---

# 僅存在記憶體中的短期冷卻，Render 重啟後自然重置。
USER_REPLY_COOLDOWN = 10.0
CHANNEL_REPLY_COOLDOWN = 1.0
user_reply_deadlines = {}
channel_reply_deadlines = {}
# 每個頻道在恢復正常回覆前，只允許提醒一次。
cooldown_warned_channels = set()


def check_reply_cooldown(user_id, channel_id):
    """檢查並重設兩項冷卻；呼叫端須在第一次 await 前執行。"""
    now = time.monotonic()
    # 移除過期資料，避免長期運作時累積所有曾觸發的使用者與頻道。
    for deadlines in (user_reply_deadlines, channel_reply_deadlines):
        for key in [key for key, deadline in deadlines.items() if deadline <= now]:
            del deadlines[key]
    cooling_down = user_id in user_reply_deadlines or channel_id in channel_reply_deadlines
    # 正常觸發或冷卻中重複觸發，都從這次訊息重新計時。
    user_reply_deadlines[user_id] = now + USER_REPLY_COOLDOWN
    channel_reply_deadlines[channel_id] = now + CHANNEL_REPLY_COOLDOWN
    return cooling_down


@bot.tree.command(name="unmute", description="慈善家請睜眼 你要幫助的是誰")
@app_commands.describe(member="要解除禁言的人")
async def unmute(interaction: discord.Interaction, member: discord.Member):
    # 所有人皆可使用；先延後回覆，避免 API 操作較慢導致互動逾時。
    # defer 已完成初始回應，後面統一編輯同一則回覆，不再 send_message 第二次。
    await interaction.response.defer(thinking=True)
    try:
        await member.timeout(None)
    except discord.Forbidden:
        logger.warning('解除禁言權限不足 member_id=%s', member.id)
        result = '官位不夠大 請前往儲值口充值'
    except Exception:
        logger.exception('解除禁言失敗 member_id=%s', member.id)
        result = '解除禁言失敗，請稍後再試。'
    else:
        result = f'{interaction.user.mention} 已拯救 {member.mention} 的言論自由'
        # 解禁成功與還原暱稱分開處理，避免部分失敗被誤報為解禁失敗。
        try:
            await member.edit(nick=None)
        except discord.Forbidden:
            logger.warning('已解除禁言，但還原暱稱權限不足 member_id=%s', member.id)
            result += '\n但 bot 權限不足，無法還原暱稱。'
        except Exception:
            logger.exception('已解除禁言，但還原暱稱失敗 member_id=%s', member.id)
            result += '\n但還原暱稱失敗，請稍後再試。'
    await interaction.edit_original_response(content=result)

@bot.event
async def on_ready():
    logger.info('Discord 已就緒 user=%s', bot.user)
    
    # 啟動、喚醒或重連都可能觸發 on_ready；此處不建立頻道或發送起司。
    # 歡迎訊息只由下方 on_guild_join 在新建指定頻道後發送。

    # Slash 指令已在 setup_hook 同步，重連時不重複同步。


@bot.event
async def on_disconnect():
    # 短暫斷線先交給 discord.py 既有的重連機制，不在這裡強制重啟。
    logger.warning('Discord 已斷線，等待內建重連；/readyz 將依實際就緒狀態回應')


@bot.event
async def on_resumed():
    # 成功恢復既有 Gateway session 時可能不觸發 on_ready，需另外記錄。
    logger.info('Discord 已恢復既有連線')


@bot.event
async def on_guild_join(guild):
    # 加入伺服器時才執行初始化；指定頻道已存在則直接略過，避免重複發送。
    # 重啟不會補建被刪除的頻道，也不會補發起司。
    channel = discord.utils.get(guild.text_channels, name="留友看勞鼠")
    if channel is None:
        try:
            channel = await guild.create_text_channel("留友看勞鼠")
            # 必須成功新建頻道後才發送一次歡迎訊息。
            await channel.send("# 起司 :cheese:")
            logger.info('加入伺服器：已建立指定頻道並發送起司 guild_id=%s', guild.id)
        except Exception as e:
            logger.exception('加入伺服器：建立頻道或發送起司失敗 guild_id=%s', guild.id)
    else:
        logger.info('加入伺服器：指定頻道已存在，略過建立與起司訊息 guild_id=%s', guild.id)

@bot.event
async def on_message(message):
    # 略過所有 bot 與 webhook，避免互相回覆或對 bot 執行改名、禁言。
    if message.author.bot or message.webhook_id is not None:
        return
    # 只有會觸發回覆的訊息才計時；指定頻道完全豁免。
    # /unmute 是獨立的 Slash 指令，不經過這段冷卻判斷。
    special_channel = getattr(message.channel, 'name', None) == "留友看勞鼠"
    mentioned = bot.user is not None and bot.user in message.mentions
    triggers_reply = (
        mentioned
        or any(word in message.content for word in ("勞鼠", "老鼠", "蔣介石", "蔣中正"))
        or message.content in ("mice", "mouse")
    )
    if not special_channel and triggers_reply:
        # 不在檢查與寫入計時之間 await，避免同時到達的訊息穿透冷卻。
        if check_reply_cooldown(message.author.id, message.channel.id):
            if message.channel.id not in cooldown_warned_channels:
                # 先標記再傳送，避免同時到達的訊息重複提醒。
                cooldown_warned_channels.add(message.channel.id)
                try:
                    await message.channel.send("不要用我刷屏🗿")
                except discord.HTTPException:
                    logger.exception('冷卻提醒傳送失敗 channel_id=%s', message.channel.id)
            # 後續觸發仍重設計時，但靜默略過自動回覆。
            await bot.process_commands(message)
            return
        # 通過兩項冷卻、恢復正常回覆後，下一段冷卻可再次提醒。
        cooldown_warned_channels.discard(message.channel.id)

    # 標註後 吱吱
    if mentioned:
        await message.channel.send("吱吱")

    if special_channel:
        print(f"{message.guild.name} {message.author}: {message.content}")
        
        embed = discord.Embed(
            title="勞鼠\n",
            description=f"{message.author.mention} 是可愛的小勞鼠",
            color=discord.Colour.random(),
        )
        await message.channel.send(embed=embed)
        
        # 發送 GIF
        await message.channel.send("https://klipy.com/gifs/-24579")
        
        # 改暱稱
        try:
            await message.author.edit(nick="勞鼠")
        except discord.Forbidden:
            await message.channel.send("# 嗚嗚嗚管理員濫權")
            
        # 禁言 10 分鐘
        try:
            duration = datetime.timedelta(minutes=10)
            await message.author.timeout(duration)
        except:
            await message.channel.send("# 羨慕了好大的官威")
    else:
        if "勞鼠" in message.content :
            await message.channel.send("吱吱")
        elif "老鼠" in message.content :
            await message.channel.send("你才老鼠")
        elif message.content == "mice" or message.content == "mouse" :
            await message.channel.send("ん？(要素察覺")

    # 關鍵字圖片回覆獨立判斷，保留上方原有回覆；兩個名字同時出現也只傳一次。
    if "蔣介石" in message.content or "蔣中正" in message.content:
        # 固定圖片須隨 Git 部署，不依賴 Render 執行期間寫入的非持久化檔案。
        image_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "image", "ROCfather.jpg")
        try:
            # 每次建立新的附件，傳送完成或失敗時都釋放檔案資源。
            picture = discord.File(image_path)
            try:
                await message.channel.send(file=picture)
            finally:
                picture.close()
            # 圖片成功傳送後，再接上完整文字。
            await message.channel.send(
                '在反攻前的41秒內，南京再次響起了蔣介石的號令。「安定內部。」「集中兵力。」「固守長江。」「反攻大陸。」 \n'
                '毛澤東明白，自己再也沒有任何機會阻止國民政府完成最後的反攻部署。國民革命軍的攻勢如同驟然爆發的洪流一般，在戰場上掀起漫天塵土。'
                '共軍原本引以為傲的防線，在猛烈攻勢之下接連瓦解。硝煙散去，戰場廢墟之中，毛澤東全力穩住局勢，無力地站在殘破的陣地旁。'
                '蔣介石緩緩走到毛澤東面前。毛澤東立刻強迫自己重新振作，堂堂正正站在蔣介石面前。然而，局勢早已悄然發生變化。'
                '蔣介石看著眼前的戰場，淡淡地說：「看來，完成得還算不錯。」誰能想到，毛澤東與共產黨拼盡全力想阻止的，竟然只是蔣介石剛剛完成的一套臨時作戰部署。'
                '短短41秒內，蔣介石見招拆招，面對瞬息萬變的戰局，連續完成數個幾乎可以編入國共內戰教科書的隨機應變操作。'
                '旁觀戰局的將領們呆呆地看著地圖，仍然無法相信眼前發生的一切。\n「也就是說……」\n「沒錯。」\n「是蔣介石贏了！」'
            )
        except OSError:
            logger.exception('關鍵字圖片無法讀取 path=%s', image_path)
        except discord.HTTPException:
            logger.exception('關鍵字圖片或文字傳送失敗 channel_id=%s', message.channel.id)
    await bot.process_commands(message)

# --- 啟動 ---
if __name__ == "__main__":
    logger.info('開始啟動 bot')
    # 必須先檢查 TOKEN，再啟動 HTTP，避免設定缺失卻留下正常網頁。
    if not TOKEN or not TOKEN.strip():
        logger.error('找不到 TOKEN 環境變數，Discord bot 無法登入')
        raise SystemExit(1)
    keep_alive()
    try:
        bot.run(TOKEN)
    except Exception:
        logger.exception('Discord bot 因致命錯誤退出')
        raise SystemExit(1)
    finally:
        # HTTP 使用 daemon 執行緒，主程序退出時不會留下 Flask 空殼。
        logger.info('Discord bot 主程序已結束，HTTP 服務隨程序關閉')
