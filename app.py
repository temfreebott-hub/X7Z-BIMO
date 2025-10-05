# strong_async_server_v5.py
import asyncio
import json
import os
import time
import traceback
from aiohttp import ClientSession, TCPConnector, ClientTimeout, ClientError
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
from flask import Flask, request, jsonify
import threading

app = Flask(__name__)
ACCOUNTS_FILE = 'a.json'

KEY = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
IV  = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])

workers = {}
workers_lock = threading.Lock()

def load_accounts():
    if os.path.exists(ACCOUNTS_FILE):
        try:
            with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except json.JSONDecodeError:
            return {}
    return {}

def encrypt_data(plain_text):
    if isinstance(plain_text, str):
        plain_bytes = bytes.fromhex(plain_text)
    else:
        plain_bytes = plain_text
    cipher = AES.new(KEY, AES.MODE_CBC, IV)
    return cipher.encrypt(pad(plain_bytes, AES.block_size)).hex()

def encode_id(number):
    number = int(number)
    encoded_bytes = []
    while True:
        byte = number & 0x7F
        number >>= 7
        if number:
            byte |= 0x80
        encoded_bytes.append(byte)
        if not number:
            break
    return bytes(encoded_bytes).hex()

class AsyncWorker:
    def __init__(self, uid, enc_data, min_interval=0.5, concurrency=100):
        self.uid = uid
        self.enc_data = enc_data
        self.min_interval = float(min_interval)
        self.concurrency = int(concurrency)
        self._task = None
        self._stop = asyncio.Event()
        self.stats = {
            "uid": uid,
            "success": 0,
            "failures": 0,
            "attempts": 0,
            "last_error": None,
            "start_time": time.time(),
            "avg_success_rate": 0,
            "duration": 0
        }

    async def fetch_token(self, session, uid, pwd):
        url = f"https://zix-bot.vercel.app/get?uid={uid}&password={pwd}"
        try:
            async with session.get(url, timeout=ClientTimeout(total=5)) as r:
                if r.status == 200:
                    data = await r.json()
                    return data[0]["token"] if isinstance(data, list) else data.get("token")
        except:
            return None
        return None

    async def get_tokens_fast(self, session):
        accounts = load_accounts()
        if not accounts:
            return []
        tasks = [self.fetch_token(session, uid, pwd) for uid, pwd in accounts.items()]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        tokens = [r for r in results if isinstance(r, str) and r]
        return tokens

    async def send_request(self, session, token):
        url = "https://clientbp.ggblueshark.com/RequestAddingFriend"
        headers = {
            "Authorization": f"Bearer {token}",
            "X-Unity-Version": "2018.4.11f1",
            "X-GA": "v1 1",
            "ReleaseVersion": "OB50",
            "Content-Type": "application/x-www-form-urlencoded",
            "Connection": "Keep-Alive",
            "User-Agent": "Dalvik/2.1.0 (Linux; Android 9)"
        }
        data = bytes.fromhex(self.enc_data)
        try:
            async with session.post(url, headers=headers, data=data, timeout=ClientTimeout(total=6)) as r:
                text = await r.text()
                return r.status, text
        except ClientError as e:
            return 0, str(e)
        except asyncio.TimeoutError:
            return 0, "timeout"

    async def loop(self):
        connector = TCPConnector(limit=0, force_close=False, enable_cleanup_closed=True)
        timeout = ClientTimeout(total=None)
        async with ClientSession(connector=connector, timeout=timeout) as session:
            while not self._stop.is_set():
                try:
                    tokens = await self.get_tokens_fast(session)
                    if not tokens:
                        self.stats["last_error"] = "no_tokens"
                        await asyncio.sleep(self.min_interval)
                        continue

                    # إرسال كل التوكنات دفعة واحدة بشكل متوازي
                    sem = asyncio.Semaphore(self.concurrency)
                    async def sem_task(tkn):
                        async with sem:
                            status, msg = await self.send_request(session, tkn)
                            self.stats["attempts"] += 1
                            if status == 200:
                                self.stats["success"] += 1
                            else:
                                self.stats["failures"] += 1
                                self.stats["last_error"] = msg

                    tasks = [asyncio.create_task(sem_task(t)) for t in tokens]
                    await asyncio.gather(*tasks, return_exceptions=True)

                    # تحديث معدل النجاح والمدة
                    if self.stats["attempts"] > 0:
                        self.stats["avg_success_rate"] = round(self.stats["success"] / self.stats["attempts"], 4)
                    self.stats["duration"] = round(time.time() - self.stats["start_time"], 2)

                    await asyncio.sleep(self.min_interval)  # وقت انتظار قصير قبل الدورة التالية

                except Exception as e:
                    self.stats["failures"] += 1
                    self.stats["last_error"] = str(e)
                    traceback.print_exc()
                    await asyncio.sleep(self.min_interval)

    def start_background(self):
        loop = asyncio.new_event_loop()
        def runner():
            asyncio.set_event_loop(loop)
            self._task = loop.create_task(self.loop())
            loop.run_until_complete(self._task)
        t = threading.Thread(target=runner, daemon=True)
        t.start()
        self._thread = t

    def stop(self):
        self._stop.set()

@app.route('/SPM', methods=['GET'])
def start_handler():
    uid = request.args.get("uid")
    if not uid or not uid.isdigit():
        return jsonify({"error": "يرجى تقديم UID صحيح"}), 400
    try:
        enc_id = encode_id(uid)
        payload = f"08a7c4839f1e10{enc_id}1801"
        enc_data = encrypt_data(payload)
    except Exception as e:
        return jsonify({"error": f"فشل تجهيز البيانات: {e}"}), 500
    min_interval = float(request.args.get("interval", 0.5))
    concurrency = int(request.args.get("concurrency", 100))
    if min_interval < 0.1:
        return jsonify({"error": "min interval too low"}), 400
    with workers_lock:
        if uid in workers:
            return jsonify({"status": "العامل قيد التشغيل مسبقًا", "uid": uid}), 200
        worker = AsyncWorker(uid=uid, enc_data=enc_data, min_interval=min_interval, concurrency=concurrency)
        worker.start_background()
        workers[uid] = worker
    return jsonify({"status": "بدأ الإرسال في الخلفية", "uid": uid, "min_interval": min_interval, "concurrency": concurrency}), 200

@app.route('/SPM/stop', methods=['GET'])
def stop_handler():
    uid = request.args.get("uid")
    if not uid:
        return jsonify({"error": "قدم uid لإيقاف العامل"}), 400
    with workers_lock:
        w = workers.get(uid)
        if not w:
            return jsonify({"status": "العامل غير موجود"}), 404
        w.stop()
        del workers[uid]
    return jsonify({"status": "تم إيقاف العامل", "uid": uid}), 200

@app.route('/SPM/status', methods=['GET'])
def status_handler():
    uid = request.args.get("uid")
    with workers_lock:
        if uid:
            w = workers.get(uid)
            if not w:
                return jsonify({"status": "لا يوجد عامل لهذا uid"}), 404
            stats = {
                "uid": w.stats["uid"],
                "success": w.stats["success"],
                "failures": w.stats["failures"],
                "attempts": w.stats["attempts"],
                "avg_success_rate": w.stats["avg_success_rate"],
                "duration_seconds": w.stats["duration"],
                "last_error": w.stats["last_error"]
            }
            return jsonify(stats), 200
        keys = list(workers.keys())
    return jsonify({"active_workers": keys}), 200

@app.route('/')
def home():
    with workers_lock:
        active = list(workers.keys())
    return jsonify({
        "status": "الخادم يعمل",
        "active_workers": active,
        "usage": "GET /SPM?uid=...&interval=0.5&concurrency=100"
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)