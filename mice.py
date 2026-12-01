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
    # 標註後 吱吱
    if bot.user and bot.user in message.mentions:
        await message.channel.send("吱吱")

    if message.channel.name == "留友看勞鼠":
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
