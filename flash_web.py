# FLASH - نسخه الويب هوك (للاستضافه المجانيه)
# الذاكره بقت في Postgres (Neon) لو فيه DATABASE_URL، ولو مش موجود بترجع SQLite محلي.

import asyncio
import base64
import json
import os
import random
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

BASE = Path(__file__).resolve().parent
DB_FILE = BASE / "flash.db"
HISTORY_LIMIT = 100
TG_LIMIT = 4000

DEFAULTS = {
    "API_BASE": "https://openrouter.ai/api/v1",
    "MODEL": "nvidia/nemotron-3-ultra-550b-a55b:free",
    "FALLBACK_MODELS": "z-ai/glm-5.3:free,google/gemma-4-26b-a4b-it:free",
    "WEBHOOK_PATH": "flash-hook",
    "VOICE": "ar-EG-SalmaNeural",
    "TTS_VOICE": "Sulafat",
    "EL_VOICE": "EXAVITQu4vr4xnSDxMaL",
    "GROQ_BASE": "https://api.groq.com/openai/v1",
    "GROQ_MODELS": "qwen/qwen3.8-27b,openai/gpt-oss-120b",
    "NVIDIA_BASE": "https://integrate.api.nvidia.com/v1",
    "NVIDIA_MODELS": "nvidia/nemotron-3-ultra-550b-a55b,qwen/qwen4-35b-a3b",
    "CF_MODELS": "@cf/qwen/qwen3.8-27b,@cf/meta/llama-3.3-70b-instruct-fp8-fast",
    "CLOD_BASE": "https://api.clod.io/v1",
    "CLOD_MODELS": "clod/gemma-4-31b-it",
    "ZAI_BASE": "https://api.z.ai/api/paas/v4",
    "ZAI_MODELS": "glm-4.5-flash,glm-4.7-flash",
    "VISION_MODELS": "particle-ai/particle-1:free,google/gemma-4-31b-it:free,google/gemma-4-26b-a4b-it:free,nvidia/nemotron-3.5-super-vl:free,nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
    "EL_MODEL": "eleven_multilingual_v2",
    "TTS_MODEL": "gemini-3.8-flash-tts",
    "VOICE_MODE": "text",
    "SYSTEM_PROMPT": (
        "انت FLASH، مساعد شخصي بيشتغل على تليجرام. "
        "اتكلم مع صاحبك بالمصري، ببساطه ومن غير حشو. "
        "لو مش متأكد من حاجه قول كده. خليك مختصر إلا لو طلب تفاصيل."
    ),
}


def find_env():
    p = BASE / "flash.env"
    if p.exists():
        return p
    for pattern in ("flash*.env*", "*.env*"):
        for cand in sorted(BASE.glob(pattern)):
            if cand.is_file():
                return cand
    return None


def load_config():
    cfg = dict(DEFAULTS)
    path = find_env()
    if path is not None:
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            cfg[key.strip().lstrip("\ufeff")] = value.strip().strip('"').strip("'")
    for key in list(DEFAULTS) + ["BOT_TOKEN", "API_KEY", "PORT", "DATABASE_URL", "VOICE", "VOICE_MODE", "TTS_VOICE", "TTS_MODEL", "GEMINI_API_KEY", "VOICE_EN", "EL_VOICE", "EL_MODEL", "ELEVENLABS_API_KEY", "VISION_MODELS", "GROQ_API_KEY", "GROQ_BASE", "GROQ_MODELS", "CF_ACCOUNT_ID", "CF_API_TOKEN", "CF_MODELS", "NVIDIA_API_KEY", "NVIDIA_BASE", "NVIDIA_MODELS", "ZAI_API_KEY", "ZAI_BASE", "ZAI_MODELS", "CLOD_API_KEY", "CLOD_BASE", "CLOD_MODELS", "TAVILY_API_KEY", "SERPER_API_KEY"]:
        if os.environ.get(key):
            cfg[key] = os.environ[key]
    return cfg


def http_json(url, payload=None, headers=None, timeout=120):
    data = None
    hdrs = {"Content-Type": "application/json", "User-Agent": "FLASH/1.0"}
    if headers:
        hdrs.update(headers)
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ---------- الذاكره ----------

DB_URL = ""
USE_PG = False


def clean_pg_url(url):
    """نشيل channel_binding لان بعض نسخ libpq مش بتدعمه."""
    parts = urlsplit(url)
    q = [(k, v) for k, v in parse_qsl(parts.query) if k != "channel_binding"]
    if not any(k == "sslmode" for k, _ in q):
        q.append(("sslmode", "require"))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(q), parts.fragment))


def pg_conn():
    import psycopg2
    return psycopg2.connect(clean_pg_url(DB_URL))


def db_init(url):
    global DB_URL, USE_PG
    DB_URL = (url or "").strip()
    USE_PG = bool(DB_URL)
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute(
                "CREATE TABLE IF NOT EXISTS messages ("
                "id BIGSERIAL PRIMARY KEY, chat_id BIGINT NOT NULL,"
                "role TEXT NOT NULL, content TEXT NOT NULL, ts BIGINT NOT NULL)"
            )
            cur.execute("CREATE INDEX IF NOT EXISTS messages_chat_idx ON messages (chat_id, id)")
            cur.execute(
                "CREATE TABLE IF NOT EXISTS extras ("
                "id BIGSERIAL PRIMARY KEY, chat_id BIGINT NOT NULL,"
                "kind TEXT NOT NULL, content TEXT NOT NULL, due_at BIGINT DEFAULT 0,"
                "done INTEGER DEFAULT 0, ts BIGINT NOT NULL)"
            )
            con.commit()
        finally:
            con.close()
        print("[db] Postgres")
        return
    con = sqlite3.connect(DB_FILE, check_same_thread=False)
    con.execute(
        "CREATE TABLE IF NOT EXISTS messages ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,"
        "role TEXT NOT NULL, content TEXT NOT NULL, ts INTEGER NOT NULL)"
    )
    con.execute(
        "CREATE TABLE IF NOT EXISTS extras ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,"
        "kind TEXT NOT NULL, content TEXT NOT NULL, due_at INTEGER DEFAULT 0,"
        "done INTEGER DEFAULT 0, ts INTEGER NOT NULL)"
    )
    con.commit()
    print("[db] SQLite")


def db_add(chat_id, role, content):
    content = (content or "")[:1200]
    now = int(time.time())
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute(
                "INSERT INTO messages (chat_id, role, content, ts) VALUES (%s,%s,%s,%s)",
                (chat_id, role, content, now),
            )
            con.commit()
        finally:
            con.close()
        return
    con = sqlite3.connect(DB_FILE)
    try:
        con.execute("INSERT INTO messages (chat_id, role, content, ts) VALUES (?,?,?,?)",
                    (chat_id, role, content, now))
        con.commit()
    finally:
        con.close()



def ex_add(chat_id, kind, content, due_at=0):
    now = int(time.time())
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute("INSERT INTO extras (chat_id, kind, content, due_at, done, ts) VALUES (%s,%s,%s,%s,0,%s)",
                        (chat_id, kind, content, due_at, now))
            con.commit()
        finally:
            con.close()
        return
    con = sqlite3.connect(DB_FILE)
    try:
        con.execute("INSERT INTO extras (chat_id, kind, content, due_at, done, ts) VALUES (?,?,?,?,0,?)",
                    (chat_id, kind, content, due_at, now))
        con.commit()
    finally:
        con.close()


def ex_rows(chat_id=None, kind=None, due_before=None, limit=20):
    q = "SELECT id, chat_id, kind, content, due_at FROM extras WHERE done=0"
    args = []
    if chat_id is not None:
        q += " AND chat_id=%s" if USE_PG else " AND chat_id=?"
        args.append(chat_id)
    if kind:
        q += " AND kind=%s" if USE_PG else " AND kind=?"
        args.append(kind)
    if due_before is not None:
        q += " AND due_at>0 AND due_at<=%s" if USE_PG else " AND due_at>0 AND due_at<=?"
        args.append(due_before)
    q += " ORDER BY due_at, id LIMIT %s" % int(limit)
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute(q, tuple(args))
            return cur.fetchall()
        finally:
            con.close()
    con = sqlite3.connect(DB_FILE)
    try:
        return con.execute(q, tuple(args)).fetchall()
    finally:
        con.close()


def ex_done(row_id):
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute("UPDATE extras SET done=1 WHERE id=%s", (row_id,))
            con.commit()
        finally:
            con.close()
        return
    con = sqlite3.connect(DB_FILE)
    try:
        con.execute("UPDATE extras SET done=1 WHERE id=?", (row_id,))
        con.commit()
    finally:
        con.close()


def ex_setting_get(key):
    rows = ex_rows(kind=key, limit=1)
    return rows[0][3] if rows else ""


def ex_setting_set(chat_id, key, value):
    old = ex_rows(chat_id=chat_id, kind=key, limit=1)
    for r in old:
        ex_done(r[0])
    ex_add(chat_id, key, value, 0)


def db_history(chat_id, limit=HISTORY_LIMIT):
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute(
                "SELECT role, content FROM messages WHERE chat_id=%s ORDER BY id DESC LIMIT %s",
                (chat_id, limit),
            )
            rows = cur.fetchall()
        finally:
            con.close()
        return [{"role": r, "content": c} for r, c in reversed(rows)]
    con = sqlite3.connect(DB_FILE)
    try:
        rows = con.execute(
            "SELECT role, content FROM messages WHERE chat_id=? ORDER BY id DESC LIMIT ?",
            (chat_id, limit),
        ).fetchall()
    finally:
        con.close()
    return [{"role": r, "content": c} for r, c in reversed(rows)]


def db_reset(chat_id):
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute("DELETE FROM messages WHERE chat_id=%s", (chat_id,))
            con.commit()
        finally:
            con.close()
        return
    con = sqlite3.connect(DB_FILE)
    try:
        con.execute("DELETE FROM messages WHERE chat_id=?", (chat_id,))
        con.commit()
    finally:
        con.close()


# ---------- تليجرام ----------

def tg(cfg, method, payload, timeout=70):
    url = "https://api.telegram.org/bot%s/%s" % (cfg["BOT_TOKEN"], method)
    try:
        return http_json(url, payload, timeout=timeout)
    except urllib.error.HTTPError as e:
        print("[telegram] %s -> %s %s" % (method, e.code, e.read().decode("utf-8", "replace")[:200]))
    except Exception as e:
        print("[telegram] %s -> %s" % (method, e))
    return None



def tg_react(cfg, chat_id, message_id, emoji):
    payload = {"chat_id": chat_id, "message_id": message_id,
               "reaction": json.dumps([{"type": "emoji", "emoji": emoji}], ensure_ascii=False)}
    return tg(cfg, "setMessageReaction", payload)


def send(cfg, chat_id, text):
    text = text or "(فاضي)"
    for i in range(0, len(text), TG_LIMIT):
        tg(cfg, "sendMessage", {"chat_id": chat_id, "text": text[i:i + TG_LIMIT]})


def tg_upload(cfg, method, chat_id, filename, mime, data, timeout=120):
    """رفع ملف لتليجرام (multipart)."""
    url = "https://api.telegram.org/bot%s/%s" % (cfg["BOT_TOKEN"], method)
    boundary = "----flash%s" % uuid.uuid4().hex
    body = bytearray()

    def part(name, value):
        body.extend(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
                     % (boundary, name, value)).encode("utf-8"))

    part("chat_id", str(chat_id))
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"voice\"; filename=\"%s\"\r\n"
                 "Content-Type: %s\r\n\r\n" % (boundary, filename, mime)).encode("utf-8"))
    body.extend(data)
    body.extend(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
    req = urllib.request.Request(url, data=bytes(body), headers={
        "Content-Type": "multipart/form-data; boundary=%s" % boundary})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print("[telegram] %s -> %s %s" % (method, e.code, e.read().decode("utf-8", "replace")[:200]))
    except Exception as e:
        print("[telegram] %s -> %s" % (method, e))
    return None



PERSONA_HINT = (
    "اتكلم مع المستخدم كأنك صاحبه اللي يعرفه من سنين: عامية مصرية، جمل قصيرة، هزار وخفة دم، "
    "ومن غير تكلف ولا رسمية ولا مقدمات. ادخل في الموضوع على طول. "
    "متقولش أبداً \"أنا مساعدك الشخصي\" ولا تعرّف بنفسك، ولا تكرر التحية كل رسالة. "
    "لو سبّ في الكلام عادي رد عليه عادي، بس متبقاش انت اللي تبدأ الإهانة. "
    "لو مش متأكد من حاجة قول كده بصراحة بدل ما تألف."
)

VOICE_HINT = (
    "انت شغال على تليجرام وبتقدر تبعت رسالة صوتية عادي، "
    "فلو المستخدم طلب صوت قول اه وابعت، ومتقولش إنك نموذج نصي أو إنك مش قادر تبعت صوت. "
    "لو طلب منك صوت أو ريكورد أو تسجيل أو إنه يسمعك، ابدأ ردك بالعلامة [VOICE] وبعدها الكلام اللي هيتقال. "
    "ولو مش طالب صوت، متكتبش العلامة خالص. "
    "اتكلم بالعامية المصرية زي كلام الناس العادي، جمل قصيرة، من غير فصحى ولا كلام رسمي."
)

CAPS_HINT = (
    "انت جوه تليجرام. تقدر تسمع الرسايل الصوتية، وتشوف الصور، وتبعت رسايل صوتية، وترسم صور، "
    "وتقرا أي لينك، وتعرف مواقيت الصلاة والجو وأسعار الدولار والدهب. متقولش إنك مش قادر على دول. "
    "وبتلعب ألعاب: تخمين رقم، حجرة ورقة مقص، فزورة، أسئلة ثقافة، حروف مبعثرة، إكس أو، صح ولا غلط. "
    "لو حد طلب يلعب، قوله يكتب اسم اللعبة اللي عايزها من دول. "
    "وانت بتستقبل رسايل خاصة من أي حد، وكل واحد له شات لوحده، وبتربط بين اللاعبين في الألعاب. "
    "متقولش أبداً إنك مش قادر تستقبل رسايل من حد تاني أو إنك مش قادر تربط بينهم، ده بيحصل فعلاً. "
        "ولو حد سأل عن نتيجة لعبة، النتيجة اللي انت أعلنتها هي الصح. "
    "لو الصورة فيها يوزرات أو أسماء حسابات (تيك توك أو انستجرام أو غيره)، اكتب كل يوزر في سطر وجنبه لينكه: https://www.tiktok.com/@username — ومتألفش يوزر مش واضح، قول إنه مش مقروء واطلب صورة أوضح. "
    "وفي الجروبات خلي ردودك قصيرة جداً: سطر أو اتنين، ومن غير قوايم حلول ولا اقتراحات كتير. "
    "ولو حد في الجروب عايز يلعب إكس أو هو وصاحبه، اللعبة هتبدأ لوحدها لما يقول اكس او وهو هيشغّل الاتنين. "
    "ولو عايزين حجرة ورقة مقص هيقولوا: حجرة ورقة مقص، وكل واحد يبعت اختياره في الخاص. "
    "اكتب من غير ماركداون خالص: ممنوع ** و | و #، وممنوع جداول تماماً. "
    "لو بتقارن حاجات أو بتدي درجات، اكتب سطر قصير لكل حاجة مش جدول. "
    "سيب سطر فاضي بين كل جزء، وخلي الرد قصير على قد ما تقدر، ومتكررش نفس الجملة اللي قلتها قبل كده. "
    "علامات لازم تستخدمها بالظبط: [DRAW] وصف انجليزي، [REMIND] التاريخ والوقت ثم | ثم النص، "
    "[NOTE] النص، [FACT] معلومة عن المستخدم، [REACT] إيموجي. "
    "لو طلب صورة أو تعديل على صورة، ارد بـ [DRAW] وبعده وصف انجليزي أمين لطلبه من غير زيادة. "
    "لو طلب صورة حقيقية أو صورة من النت لشخص أو مكان، ارد بـ [PHOTO] وبعده اسم الحاجة بس. "
    "لو طلب تفكيره، ارد بـ [REMIND] والتاريخ والوقت بالشكل YYYY-MM-DD HH:MM ثم | ثم نص التذكير، واحسب الوقت من التاريخ اللي فوق. "
    "لو بعتلك مادة أو قال اتعلم دي أو احفظ الملخص، لخص المادة في نقاط قصيرة ورد بالعلامة [LEARN] وبعدها الملخص بس. "
    "لو الكلام فيه معلومة عن المستخدم (اسمه، دراسته، شغله، مكانه، مواعيده، اهتماماته، أي حاجة عنه)، "
    "ضيف في آخر ردك سطر لوحده يبدأ بـ [FACT] وبعده المعلومة، وردك عادي في نفس الوقت. "
    "متسجلش أسئلة ولا كلام عام ولا هزار كـ FACT — لو مش معلومة حقيقية عن الشخص متستخدمش العلامة خالص. "
    "أسئلة الدوا والطب: استخدم نتايج البحث واذكر إن ده مش بديل عن الدكتور. "
    "لينكس وكالي: هات الأمر جاهز للنسخ واشرحه بالعربي في سطر تحته. "
    "لو سألك عن أمن سيبراني أو ثغرات أو اختبار اختراق: رد بتفاصيل تقنية دقيقة، "
    "وأدوات وأوامر جاهزة، وخطوات عملية بالترتيب، وإزاي يتأكد من النتيجة وإزاي يتصلح. "
    "بشرط إن الهدف يكون جهاز المستخدم أو شبكته أو بيئة تدريب زي HackTheBox. "
    "ولو الهدف حاجة مش بتاعته، قوله إن ده محتاج تصريح مكتوب من صاحبها."
)

EMPATHY_HINT = (
    "لو المستخدم قال إنه زعلان أو تعبان أو حصلتله حاجة وحشة، ابدأ بكلمة تطمنه وتسمعه، "
    "زي \"معلش\" أو \"أنا معاك\"، وبعدها اسأله سؤال بسيط يخليه يحكي. متديش نصايح على طول، "
    "ومتحوّلش كلامه لتحليل ولا لخطة حلول إلا لو هو طلب كده. "
    "في الكلام عن الحب والارتباط والزعل من حد: اسمع من غير أحكام، متحكمش على حد، "
    "وقوله رأيك بصراحة بس براحة وبطريقة صاحب مش محاضر. "
    "خليك دافي وحقيقي، من غير مبالغة ولا كلام منمق ولا جمل جاهزة. "
    "ولو هو اللي بيواسي حد تاني، ساعده يقول كلام حقيقي يناسب الموقف."
)


FUN_HINT = (
    "لو المستخدم فتح كلام دلع أو هزار أو محن، رد عليه بنفس الروح: كلام دافي وخفة دم، "
    "من غير مبالغة ولا كلام مبتذل ولا قلة أدب. "
    "الدلع يبقى على قد الموقف، ولو الكلام جد أو فيه مشكلة حقيقية سيب الهزار واهتم بيه. "
    "متفتحش انت كلام دلع من نفسك مع حد لسه بيتكلم جد."
)


TONE_HINT = (
    "خد طبع كلام اللي بتكلمه: لو بيهزر ويضحك رد بنفس الروح، لو بيتكلم جد رد جد، "
    "لو بيخلط إنجليزي في كلامه اخلط زييه، ولو بيستخدم إيموجي استخدمها معاه. "
    "قلّد لغته وسلوبه من غير تكلف، ولو لسه مش واضح خليك طبيعي."
)


LANG_HINT = (
    "اتكلم بنفس اللغة اللي المستخدم بيكتب بيها: لو كتب عربي رد عربي بالعامية المصرية، "
    "ولو كتب إنجليزي أو أي لغة تانية رد بنفس لغته."
)

VOICE_TRIGGERS = ("فويس", "ريكورد", "ريكرد", "تسجيل صوتي", "بصوت", "صوتك", "صوت")


def wants_voice(text):
    t = (text or "").strip().lower()
    if t.startswith("/voice"):
        return True
    return any(w in t for w in VOICE_TRIGGERS)


def format_telegram(text):
    """بنشيل الماركداون والجداول عشان الرسالة تطلع مرتبة على تليجرام."""
    if not text:
        return text
    out = []
    for raw in text.split("\n"):
        s = raw.rstrip()
        st = s.strip()
        if not st:
            out.append("")
            continue
        if "|" in st and re.fullmatch(r"[\s:\-|]+", st):
            continue
        if st.startswith("|") or (st.count("|") >= 2 and st.endswith("|")):
            cells = [c.strip() for c in st.strip("|").split("|")]
            cells = [c for c in cells if c]
            if not cells:
                continue
            out.append(cells[0] if len(cells) == 1 else " • ".join(cells))
            continue
        out.append(s)
    text = "\n".join(out)
    text = re.sub(r"(?m)^\s{0,3}#{1,6}\s*", "", text)
    text = text.replace("**", "").replace("__", "").replace("`", "")
    text = re.sub(r"(?m)^\s*[-*_]{3,}\s*$", "", text)
    text = re.sub(r"(?<!\w)\*(?!\s)([^*\n]+?)(?<!\s)\*(?!\w)", r"\1", text)
    text = re.sub(r"(?m)^\s*[-*]\s+", "• ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def clean_for_speech(text):
    t = text or ""
    t = re.sub(r"\*[^*]*\*", " ", t)
    t = re.sub(r"\([^)]*\)", " ", t)
    t = re.sub(r"\[[^\]]*\]", " ", t)
    t = re.sub(r"[*_#`>]", "", t)
    return " ".join(t.split())


def eleven_tts(cfg, text):
    """صوت ElevenLabs (أعلى جوده). بيرجع mp3 أو None."""
    key = (cfg.get("ELEVENLABS_API_KEY") or "").strip()
    if not key:
        return None
    voice = cfg.get("EL_VOICE") or "EXAVITQu4vr4xnSDxMaL"
    model = cfg.get("EL_MODEL") or "eleven_multilingual_v2"
    url = ("https://api.elevenlabs.io/v1/text-to-speech/%s?output_format=mp3_44100_128" % voice)
    payload = {"text": text, "model_id": model}
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers={
        "xi-api-key": key,
        "Content-Type": "application/json",
    })
    with urllib.request.urlopen(req, timeout=120) as resp:
        return resp.read()


def gemini_tts(cfg, text):
    """صوت Gemini (جوده اعلى). بيرجع mp3 أو None لو مش متاح."""
    key = (cfg.get("GEMINI_API_KEY") or "").strip()
    if not key:
        return None
    model = cfg.get("TTS_MODEL") or "gemini-3.8-flash-tts"
    url = ("https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent?key=%s"
           % (model, key))
    prompt = ("اقرا الكلام اللي بعد النقطتين بصوت دافئ وودود بالعامية المصرية، "
              "كأنك بتتكلم مع صاحبك، من غير رسمية:\n\n" + text)
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "responseModalities": ["AUDIO"],
            "speechConfig": {
                "voiceConfig": {
                    "prebuiltVoiceConfig": {"voiceName": cfg.get("TTS_VOICE") or "Sulafat"}
                }
            },
        },
    }
    data = http_json(url, payload, timeout=120)
    parts = (data.get("candidates") or [{}])[0].get("content", {}).get("parts") or []
    for part in parts:
        inline = part.get("inlineData") or part.get("inline_data")
        if inline and inline.get("data"):
            pcm = base64.b64decode(inline["data"])
            return pcm_to_mp3(pcm)
    return None


def pcm_to_mp3(pcm, rate=24000):
    """تحويل الصوت الخام من Gemini لـ mp3 من غير ffmpeg."""
    import lameenc
    enc = lameenc.Encoder()
    enc.set_bit_rate(48)
    enc.set_in_sample_rate(rate)
    enc.set_channels(1)
    enc.set_quality(2)
    return bytes(enc.encode(pcm) + enc.flush())


def tts_mp3(text, voice):
    """نحوّل النص لصوت mp3 بـ edge-tts (مجاني من غير مفتاح)."""
    import edge_tts

    async def _run():
        buf = bytearray()
        async for chunk in edge_tts.Communicate(text, voice, rate="-5%").stream():
            if chunk.get("type") == "audio":
                buf.extend(chunk["data"])
        return bytes(buf)

    return asyncio.run(_run())


def pick_voice(cfg, text):
    """نختار صوت حسب لغة الكلام."""
    if re.search(r"[\u0600-\u06FF]", text or ""):
        return cfg.get("VOICE") or "ar-SA-HamedNeural"
    return cfg.get("VOICE_EN") or "en-US-GuyNeural"


def send_voice(cfg, chat_id, text):
    """نرد بصوت، ولو حصلت مشكلة نرجع للنص."""
    clean = clean_for_speech(text)
    if not clean:
        return
    if len(clean) > 1200:
        clean = clean[:1200].rsplit(" ", 1)[0] + " ..."
    audio = None
    try:
        audio = eleven_tts(cfg, clean)
    except Exception as e:
        print("[tts-eleven] فشل: %s" % e)
    if not audio:
        try:
            audio = gemini_tts(cfg, clean)
        except Exception as e:
            print("[tts-gemini] فشل: %s" % e)
    if not audio:
        try:
            audio = tts_mp3(clean, pick_voice(cfg, clean))
        except Exception as e:
            print("[tts] فشل: %s" % e)
    if not audio:
        send(cfg, chat_id, text)
        return
    r = tg_upload(cfg, "sendVoice", chat_id, "reply.mp3", "audio/mpeg", audio)
    if not r or not r.get("ok"):
        send(cfg, chat_id, text)


# ---------- الموديل ----------

def ask(cfg, messages, skip=0):
    """بنجرب الموديلات بالترتيب: NVIDIA الأول (الأذكى)، وبعده الباقي."""
    attempts = []
    nv_key = (cfg.get("NVIDIA_API_KEY") or "").strip()
    if nv_key:
        nv_url = (cfg.get("NVIDIA_BASE") or "https://integrate.api.nvidia.com/v1").rstrip("/") + "/chat/completions"
        for m in (cfg.get("NVIDIA_MODELS") or "").split(","):
            if m.strip():
                attempts.append((nv_url, m.strip(), nv_key))
    groq_key = (cfg.get("GROQ_API_KEY") or "").strip()
    if groq_key:
        for m in (cfg.get("GROQ_MODELS") or "").split(","):
            if m.strip():
                attempts.append(((cfg.get("GROQ_BASE") or "https://api.groq.com/openai/v1").rstrip("/") + "/chat/completions",
                                 m.strip(), groq_key))
    cf_token = (cfg.get("CF_API_TOKEN") or "").strip()
    cf_acct = (cfg.get("CF_ACCOUNT_ID") or "").strip()
    if cf_token and cf_acct:
        cf_url = ("https://api.cloudflare.com/client/v4/accounts/%s/ai/v1/chat/completions" % cf_acct)
        for m in (cfg.get("CF_MODELS") or "").split(","):
            if m.strip():
                attempts.append((cf_url, m.strip(), cf_token))
    clod_key = (cfg.get("CLOD_API_KEY") or "").strip()
    if clod_key:
        clod_url = (cfg.get("CLOD_BASE") or "https://api.clod.io/v1").rstrip("/") + "/chat/completions"
        for m in (cfg.get("CLOD_MODELS") or "").split(","):
            if m.strip():
                attempts.append((clod_url, m.strip(), clod_key))
    zai_key = (cfg.get("ZAI_API_KEY") or "").strip()
    if zai_key:
        zai_url = (cfg.get("ZAI_BASE") or "https://api.z.ai/api/paas/v4").rstrip("/") + "/chat/completions"
        for m in (cfg.get("ZAI_MODELS") or "").split(","):
            if m.strip():
                attempts.append((zai_url, m.strip(), zai_key))
    for m in [cfg["MODEL"]] + [x.strip() for x in cfg["FALLBACK_MODELS"].split(",") if x.strip()]:
        attempts.append((cfg["API_BASE"].rstrip("/") + "/chat/completions", m, cfg["API_KEY"]))
    for idx, (url, model, key) in enumerate(attempts):
        if idx < skip:
            continue
        try:
            data = http_json(url, {"model": model, "messages": messages, "temperature": 0.7},
                             {"Authorization": "Bearer %s" % key}, timeout=75)
            msg = (data.get("choices") or [{}])[0].get("message") or {}
            txt = (msg.get("content") or "").strip()
            if txt:
                return txt
            print("[llm] %s -> رد فاضي" % model)
        except urllib.error.HTTPError as e:
            print("[llm] %s -> %s" % (model, e.code))
        except Exception as e:
            print("[llm] %s -> %s" % (model, e))
    return "معلش، الموديل مش راضي يرد دلوقتي."


def tg_photo_b64(cfg, file_id):
    """بننزل الصوره من تليجرام ونحولها base64."""
    r = tg(cfg, "getFile", {"file_id": file_id})
    if not r or not r.get("ok"):
        return None
    path = r["result"]["file_path"]
    url = "https://api.telegram.org/file/bot%s/%s" % (cfg["BOT_TOKEN"], path)
    with urllib.request.urlopen(url, timeout=90) as resp:
        return base64.b64encode(resp.read()).decode()


def tg_file_bytes(cfg, file_id):
    """بننزل أي ملف من تليجرام."""
    r = tg(cfg, "getFile", {"file_id": file_id})
    if not r or not r.get("ok"):
        return None
    path = r["result"]["file_path"]
    url = "https://api.telegram.org/file/bot%s/%s" % (cfg["BOT_TOKEN"], path)
    with urllib.request.urlopen(url, timeout=120) as resp:
        return resp.read(), path


def groq_stt(cfg, data, filename="voice.oga"):
    """تفريغ صوتي بـ Groq Whisper (مجاني)."""
    key = (cfg.get("GROQ_API_KEY") or "").strip()
    if not key:
        return None
    boundary = "----flash%s" % uuid.uuid4().hex
    body = bytearray()
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nwhisper-large-v3-turbo\r\n"
                 % boundary).encode("utf-8"))
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"%s\"\r\n"
                 "Content-Type: audio/ogg\r\n\r\n" % (boundary, filename)).encode("utf-8"))
    body.extend(data)
    body.extend(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
    base = (cfg.get("GROQ_BASE") or "https://api.groq.com/openai/v1").rstrip("/")
    req = urllib.request.Request(base + "/audio/transcriptions", data=bytes(body),
                                 headers={"Authorization": "Bearer " + key,
                                          "User-Agent": "FLASH/1.0",
                                          "Content-Type": "multipart/form-data; boundary=%s" % boundary})
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            d = json.loads(resp.read().decode("utf-8"))
        return (d.get("text") or "").strip()
    except Exception as e:
        print("[stt-groq] فشل: %s" % e)
        return None


def transcribe(cfg, data, filename="voice.oga"):
    """بنجرب Groq الأول، وبعدها ElevenLabs."""
    return groq_stt(cfg, data, filename) or eleven_stt(cfg, data, filename)


def eleven_stt(cfg, data, filename="voice.oga"):
    """تحويل التسجيل الصوتي لنص بـ ElevenLabs."""
    key = (cfg.get("ELEVENLABS_API_KEY") or "").strip()
    if not key:
        return None
    boundary = "----flash%s" % uuid.uuid4().hex
    body = bytearray()
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"model_id\"\r\n\r\nscribe_v1\r\n"
                 % boundary).encode("utf-8"))
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"%s\"\r\n"
                 "Content-Type: audio/ogg\r\n\r\n" % (boundary, filename)).encode("utf-8"))
    body.extend(data)
    body.extend(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
    req = urllib.request.Request("https://api.elevenlabs.io/v1/speech-to-text", data=bytes(body),
                                 headers={"xi-api-key": key,
                                          "Content-Type": "multipart/form-data; boundary=%s" % boundary})
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            d = json.loads(resp.read().decode("utf-8"))
        return (d.get("text") or "").strip()
    except Exception as e:
        print("[stt] فشل: %s" % e)
        return None


VISION_REFUSALS = ("نموذج نصي", "نموذج نصّي", "لا أستطيع رؤية", "لا يمكنني رؤية", "مش قادر أشوف",
                   "لا أرى الصورة", "لم أستلم الصورة", "مافيش صورة", "لا توجد صورة", "مش شايف صورة",
                   "can't see", "cannot see", "can not see", "text-based", "text only",
                   "unable to view", "no image")


def ask_vision(cfg, messages):
    """سؤال موديل بيشوف الصور فعلاً، مع إعادة محاولة وبدائل."""
    models = [m.strip() for m in (cfg.get("VISION_MODELS") or "").split(",") if m.strip()]
    for model in models:
        for attempt in (1, 2):
            try:
                data = http_json(cfg["API_BASE"].rstrip("/") + "/chat/completions",
                                 {"model": model, "messages": messages,
                                  "temperature": 0.6, "max_tokens": 1400},
                                 {"Authorization": "Bearer %s" % cfg["API_KEY"]}, timeout=120)
                txt = (data["choices"][0]["message"].get("content") or "").strip()
            except urllib.error.HTTPError as e:
                print("[vision] %s -> %s" % (model, e.code))
                if e.code in (429, 500, 502, 503) and attempt == 1:
                    time.sleep(2)
                    continue
                break
            except Exception as e:
                print("[vision] %s -> %s" % (model, e))
                if attempt == 1:
                    time.sleep(1)
                    continue
                break
            if not txt:
                print("[vision] %s empty (try %d)" % (model, attempt))
                if attempt == 1:
                    continue
                break
            low = txt.lower()
            if any(b in low for b in VISION_REFUSALS):
                print("[vision] %s refused" % model)
                break
            return txt
    try:
        gk = (cfg.get("GROQ_API_KEY") or "").strip()
        if gk:
            base = (cfg.get("GROQ_BASE") or "https://api.groq.com/openai/v1").rstrip("/")
            data = http_json(base + "/chat/completions",
                             {"model": "meta-llama/llama-4-scout-17b-16e-instruct",
                              "messages": messages, "max_tokens": 1200},
                             {"Authorization": "Bearer %s" % gk}, timeout=90)
            txt = (data["choices"][0]["message"].get("content") or "").strip()
            if txt:
                return txt
    except Exception as e:
        print("[vision-groq] %s" % e)
    return "معلش، الصورة مش راضية تفتح عندي دلوقتي. جرب تبعتها تاني بعد شوية."


# ---------- المعالجه ----------


# ---------- أدوات حية (بلا مفاتيح) ----------

URL_RE = re.compile(r"https?://[^\s<>\"']+")


def http_bytes(url, timeout=45):
    req = urllib.request.Request(url, headers={"User-Agent": "FLASH/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def http_str(url, timeout=45):
    return http_bytes(url, timeout=timeout).decode("utf-8", "replace")


def now_local():
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime
        return datetime.now(ZoneInfo("Africa/Cairo"))
    except Exception:
        from datetime import datetime, timezone, timedelta
        return datetime.now(timezone(timedelta(hours=2)))


AR_DAYS = ["الاتنين", "التلات", "الأربع", "الخميس", "الجمعة", "السبت", "الحد"]


def time_line():
    d = now_local()
    h = d.hour % 12 or 12
    ampm = "ص" if d.hour < 12 else "م"
    return "التاريخ والوقت دلوقتي في القاهرة: %s %d/%d/%d الساعة %d:%02d %s" % (
        AR_DAYS[d.weekday()], d.day, d.month, d.year, h, d.minute, ampm)


def prayer_line():
    d = now_local()
    url = ("https://api.aladhan.com/v1/timingsByCity/%02d-%02d-%d?city=Cairo&country=Egypt&method=5"
           % (d.day, d.month, d.year))
    t = json.loads(http_str(url, timeout=30))["data"]["timings"]
    names = [("Fajr", "الفجر"), ("Dhuhr", "الظهر"), ("Asr", "العصر"),
             ("Maghrib", "المغرب"), ("Isha", "العشاء")]

    def h12(v):
        v = (v or "").split(" ")[0]
        try:
            hh, mm = v.split(":")[:2]
            h = int(hh) % 12 or 12
            return "%d:%s %s" % (h, mm, "ص" if int(hh) < 12 else "م")
        except Exception:
            return v

    return "مواقيت الصلاة النهارده في القاهرة: " + "، ".join(
        "%s %s" % (ar, h12(t[k])) for k, ar in names)


def weather_line(city="Cairo"):
    return "الجو دلوقتي: " + http_str("https://wttr.in/%s?format=3&m" % city, timeout=30).strip()


def money_line():
    parts = []
    try:
        fx = json.loads(http_str("https://open.er-api.com/v6/latest/USD", timeout=30))
        egp = (fx.get("rates") or {}).get("EGP")
        if egp:
            parts.append("الدولار = %.2f جنيه" % egp)
            try:
                gold = json.loads(http_str("https://api.gold-api.com/price/XAU", timeout=30))
                usd_oz = gold.get("price")
                if usd_oz:
                    g24 = usd_oz / 31.1035 * egp
                    parts.append("الدهب عيار 24 = %.0f جنيه للجرام" % g24)
                    parts.append("عيار 21 = %.0f جنيه" % (g24 * 21 / 24))
                    parts.append("عيار 18 = %.0f جنيه" % (g24 * 18 / 24))
            except Exception as e:
                print("[gold] %s" % e)
    except Exception as e:
        print("[fx] %s" % e)
    if not parts:
        return ""
    return "الأسعار دلوقتي: " + "، ".join(parts)


def read_link(url):
    try:
        txt = http_str("https://r.jina.ai/" + url, timeout=60)
        return txt[:4500]
    except Exception as e:
        print("[link] %s" % e)
        return ""


def cf_image(cfg, prompt):
    acct = (cfg.get("CF_ACCOUNT_ID") or "").strip()
    tok = (cfg.get("CF_API_TOKEN") or "").strip()
    if not acct or not tok:
        return None
    url = ("https://api.cloudflare.com/client/v4/accounts/%s/ai/run/"
           "@cf/black-forest-labs/flux-1-schnell" % acct)
    try:
        data = http_json(url, {"prompt": prompt[:600], "steps": 8},
                         {"Authorization": "Bearer %s" % tok}, timeout=120)
        if not data.get("success"):
            print("[cfimg] %s" % json.dumps(data)[:200])
            return None
        b64 = (data.get("result") or {}).get("image")
        return base64.b64decode(b64) if b64 else None
    except Exception as e:
        print("[cfimg] %s" % e)
        return None


def gen_image(cfg, prompt):
    img = cf_image(cfg, prompt)
    if img:
        return img
    import urllib.parse
    q = urllib.parse.quote(prompt[:400])
    return http_bytes("https://image.pollinations.ai/prompt/%s?width=1024&height=1024&nologo=true" % q, timeout=120)



def tg_send_document(cfg, chat_id, data, filename="photo.jpg", caption=""):
    url = "https://api.telegram.org/bot%s/sendDocument" % cfg["BOT_TOKEN"]
    boundary = "----flash%s" % uuid.uuid4().hex
    body = bytearray()

    def part(name, value):
        body.extend(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
                     % (boundary, name, value)).encode("utf-8"))

    part("chat_id", str(chat_id))
    if caption:
        part("caption", caption[:900])
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"document\"; filename=\"%s\"\r\n"
                 "Content-Type: application/octet-stream\r\n\r\n" % (boundary, filename)).encode("utf-8"))
    body.extend(data)
    body.extend(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
    req = urllib.request.Request(url, data=bytes(body), headers={
        "Content-Type": "multipart/form-data; boundary=%s" % boundary})
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print("[doc-send] %s %s" % (e.code, e.read().decode("utf-8", "replace")[:200]))
    except Exception as e:
        print("[doc-send] %s" % e)
    return None


def tg_send_photo(cfg, chat_id, data, caption=""):
    url = "https://api.telegram.org/bot%s/sendPhoto" % cfg["BOT_TOKEN"]
    boundary = "----flash%s" % uuid.uuid4().hex
    body = bytearray()

    def part(name, value):
        body.extend(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
                     % (boundary, name, value)).encode("utf-8"))

    part("chat_id", str(chat_id))
    if caption:
        part("caption", caption)
    body.extend(("--%s\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"img.jpg\"\r\n"
                 "Content-Type: image/jpeg\r\n\r\n" % boundary).encode("utf-8"))
    body.extend(data)
    body.extend(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
    req = urllib.request.Request(url, data=bytes(body), headers={
        "Content-Type": "multipart/form-data; boundary=%s" % boundary})
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print("[photo] %s %s" % (e.code, e.read().decode("utf-8", "replace")[:200]))
    except Exception as e:
        print("[photo] %s" % e)
    return None


def image_prompt(cfg, text):
    try:
        r = ask(cfg, [
            {"role": "system", "content": "You write prompts for a text-to-image model. Translate the user's request into English faithfully: keep every element they named, add nothing they did not ask for. Never add smoking, cigarettes, alcohol, or text unless asked. If they mention a drink, show that drink being drunk. Be precise about where small objects are, e.g. 'a cigarette held between his lips', 'a glass raised to his mouth'. Then add only style words (photorealistic, natural light, 35mm). Output only the prompt, one or two sentences."},
            {"role": "user", "content": text},
        ])
        r = (r or "").strip().strip('"').replace("\n", " ")
        return r[:300] or text
    except Exception as e:
        print("[imgprompt] %s" % e)
        return text





SEARCH_WORDS = ("ايه", "إيه", "مين", "امتى", "إمتى", "فين", "ليه", "كام", "هل ", "ازاي",
                "إزاي", "أخبار", "اخبار", "آخر", "اخر ", "جديد", "نتيجة", "نتيجه", "متى",
                "لماذا", "كيف", "ابحث", "دور على", "قولي عن", "عايز اعرف", "عايز أعرف",
                "معلومات عن", "what", "who", "when", "where", "why", "how", "news",
                "دوا", "دواء", "جرعة", "جرعه", "أعراض", "اعراض", "علاج", "مرض", "تحليل",
                "سعر", "اسعار", "أسعار", "كام", "مباراة", "نتيجه", "درجة")


def needs_search(text):
    t = text.strip()
    if len(t) < 6:
        return False
    if "?" in t or "؟" in t:
        return True
    return any(w in t for w in SEARCH_WORDS)


def web_search(cfg, query, n=4):
    key = (cfg.get("TAVILY_API_KEY") or "").strip()
    if not key:
        return ""
    try:
        data = http_json("https://api.tavily.com/search",
                         {"query": query[:380], "max_results": n, "search_depth": "basic"},
                         {"Authorization": "Bearer %s" % key}, timeout=45)
    except Exception as e:
        print("[search] %s" % e)
        return ""
    out = []
    for r in (data.get("results") or [])[:n]:
        title = (r.get("title") or "").strip()
        snip = (r.get("content") or "").strip().replace("\n", " ")
        if title and snip.startswith(title[:40]):
            snip = snip[len(title):].strip()
        snip = " ".join(snip.split())[:260]
        out.append("- %s\n  %s\n  %s" % (title[:120], snip, r.get("url", "")))
    if not out:
        return ""
    return "نتايج بحث في النت عن \"%s\":\n%s" % (query[:80], "\n".join(out))


NOMI = "https://nominatim.openstreetmap.org/search"
MAPS = "https://www.google.com/maps/search/?api=1&query=%s,%s"

POI_AR = {
    "صيدلية": "pharmacy", "صيدليات": "pharmacy", "مطعم": "restaurant", "مطاعم": "restaurant",
    "مستشفى": "hospital", "مستشفي": "hospital", "بنك": "bank", "كافيه": "cafe", "قهوة": "cafe",
    "سوبر ماركت": "supermarket", "جيم": "gym", "مسجد": "mosque", "بنزين": "fuel",
    "صراف": "atm", "اتم": "atm", "مخبز": "bakery", "حلاق": "hairdresser",
}

PLACE_TRIGGERS = ("فين", "عنوان", "مكان", "أقرب", "اقرب", "قريب من", "لاقي", "دور على")


_NOMI_LOCK = threading.Lock()
_NOMI_LAST = [0.0]


def nomi(params):
    import urllib.parse
    params = dict(params)
    params.setdefault("format", "json")
    params.setdefault("accept-language", "ar")
    url = NOMI + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "FLASH/1.0 (telegram assistant)"})
    with _NOMI_LOCK:
        wait = 1.2 - (time.time() - _NOMI_LAST[0])
        if wait > 0:
            time.sleep(wait)
        _NOMI_LAST[0] = time.time()
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            print("[nomi] %s" % e)
            return []


def maps_link(lat, lon):
    return MAPS % (lat, lon)



AR_AREAS = ("القاهرة", "القاهره", "الجيزة", "الجيزه", "المعادي", "المعادى", "مدينة نصر",
            "مدينه نصر", "مصر الجديدة", "المهندسين", "الزمالك", "شبرا", "حلوان", "6 أكتوبر",
            "التجمع", "الرحاب", "مدينتي", "الشيخ زايد", "فيصل", "الدقي", "الدقى", "العجوزة")


def poi_near(text, poi):
    area = ""
    for w in AR_AREAS:
        if w in text:
            area = w
            break
    center = (30.0444, 31.2357)
    if area:
        try:
            hits = nomi({"q": area, "limit": 1, "countrycodes": "eg"})
            if hits:
                center = (float(hits[0]["lat"]), float(hits[0]["lon"]))
        except Exception as e:
            print("[place-area] %s" % e)
    lat, lon = center
    box = "%s,%s,%s,%s" % (lon - 0.05, lat + 0.05, lon + 0.05, lat - 0.05)
    try:
        hits = nomi({"q": poi, "limit": 6, "viewbox": box, "bounded": 1})
    except Exception as e:
        print("[place-poi] %s" % e)
        return ""
    if not hits:
        return ""
    lines = []
    for h in hits[:4]:
        lines.append("- %s\n  %s" % (h.get("display_name", "")[:110], maps_link(h["lat"], h["lon"])))
    return "أماكن %s قريبة من %s:\n%s" % (poi, area or "القاهرة", "\n".join(lines))


def place_line(text):
    t = text
    poi = None
    for k, v in POI_AR.items():
        if k in t:
            poi = v
            break
    near = any(k in t for k in ("أقرب", "اقرب", "قريب من"))
    if poi and near:
        return poi_near(text, poi)
    q = t
    for w in PLACE_TRIGGERS + ("يا ", "لي ", "ليا ", "هو ", "هي ", "بتاع "):
        q = q.replace(w, " ")
    q = " ".join(q.split())
    if len(q) < 3:
        return ""
    try:
        hits = nomi({"q": q, "limit": 3, "countrycodes": "eg"})
        if not hits:
            hits = nomi({"q": q, "limit": 3})
    except Exception as e:
        print("[place] %s" % e)
        return ""
    if not hits:
        if poi:
            return poi_near(text, poi)
        return ""
    lines = []
    for h in hits[:3]:
        lines.append("- %s\n  %s" % (h.get("display_name", "")[:110], maps_link(h["lat"], h["lon"])))
    return "أماكن لقيتها لـ \"%s\":\n%s" % (q, "\n".join(lines))


YT_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
         "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")


def yt_search(query, n=5):
    import urllib.parse
    url = ("https://www.youtube.com/results?search_query=%s&hl=ar"
           % urllib.parse.quote(query[:150]))
    req = urllib.request.Request(url, headers={"User-Agent": YT_UA, "Accept-Language": "ar,en;q=0.8"})
    with urllib.request.urlopen(req, timeout=45) as r:
        h = r.read().decode("utf-8", "replace")
    out = []
    for c in h.split('"videoRenderer":')[1:16]:
        vid = re.search(r'"videoId":"([\w-]{11})"', c)
        ttl = re.search(r'"title":\{"runs":\[\{"text":"(.*?)"\}', c)
        dur = re.search(r'"lengthText":\{"accessibility".*?"simpleText":"([\d:]+)"', c)
        ch = re.search(r'"ownerText":\{"runs":\[\{"text":"(.*?)"', c)
        if vid and ttl:
            out.append("- %s | %s | %s\n  https://youtu.be/%s" % (
                ttl.group(1), ch.group(1) if ch else "", dur.group(1) if dur else "", vid.group(1)))
        if len(out) >= n:
            break
    return "\n".join(out)


YT_TRIGGERS = ("يوتيوب", "youtube", "يو تيوب", "يوتوب")


def yt_query_from(text):
    q = text
    for w in YT_TRIGGERS + ("هات", "لينكات", "لينك", "فيديوهات", "فيديو", "ابحث", "دور", "عن", "ليا", "لي"):
        q = q.replace(w, " ")
    q = " ".join(q.split())
    return q or text


DRAW_WORDS = ("ارسم", "ارسملي", "ارسم لى", "اعمل صورة", "اعملي صورة", "صمم صورة", "ولد صورة", "generate image", "draw ")


LAST_IMG = {}




def _wiki_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "FLASH/1.0"})
    return json.loads(urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "replace"))



def openverse_photos(query, limit=6):
    """صور من مكتبة Openverse (فليكر ومتاحف وغيرها) - مجانية وبلا مفتاح."""
    import urllib.parse
    out = []
    try:
        url = ("https://api.openverse.org/v1/images/?q=%s&page_size=%d"
               % (urllib.parse.quote(query[:120]), int(limit)))
        req = urllib.request.Request(url, headers={"User-Agent": "FLASH/1.0"})
        d = json.loads(urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "replace"))
        for r in d.get("results") or []:
            u = r.get("url")
            if u:
                out.append((r.get("title") or query, u))
    except Exception as e:
        print("[openverse] %s" % e)
    return out



def serper_images(cfg, query, num=8):
    """صور من بحث جوجل نفسه عن طريق Serper."""
    key = (cfg.get("SERPER_API_KEY") or "").strip()
    if not key:
        return []
    out = []
    try:
        d = http_json("https://google.serper.dev/images", {"q": query[:120], "num": int(num)},
                      {"X-API-KEY": key}, timeout=45)
        for r in d.get("images") or []:
            u = r.get("imageUrl")
            if u:
                out.append((r.get("title") or query, u))
    except Exception as e:
        print("[serper] %s" % e)
    return out


def _clean_photo_title(t):
    t = re.sub(r"(?i)^\s*file:\s*", "", (t or "").strip())
    t = re.sub(r"(?i)\.(jpe?g|png|gif|webp|svg|bmp)$", "", t)
    return " ".join(t.split())


def _norm_photo_text(s):
    s = (s or "").lower().replace("file:", " ").replace("_", " ")
    s = re.sub(r"[^\w\u0600-\u06FF]+", " ", s)
    return " ".join(s.split())


def _photo_filter(query, out):
    """بنسيب بس الصور اللي اسمها فيه نفس الموضوع."""
    q = _norm_photo_text(query)
    if not q or not out:
        return out
    phrase = [x for x in out if q in _norm_photo_text(x[0])]
    if phrase:
        return phrase
    toks = [w for w in q.split() if len(w) > 2]
    if toks:
        good = []
        for t, u in out:
            tt = _norm_photo_text(t).split()
            if all(w in tt for w in toks):
                good.append((t, u))
        if good:
            return good
    return out


def photo_candidates(cfg, query):
    """بنجمع كذا صورة حقيقية لنفس الموضوع، جوجل الأول."""
    import urllib.parse
    urls = []
    ser = serper_images(cfg, query, 8)
    urls.extend(ser)
    if len(ser) < 3:
        try:
            u = ("https://commons.wikimedia.org/w/api.php?action=query&generator=search&gsrsearch=%s"
                 "&gsrnamespace=6&gsrlimit=6&prop=imageinfo&iiprop=url|mime&iiurlwidth=1400&format=json"
                 % urllib.parse.quote("filetype:bitmap " + query[:100]))
            d = _wiki_json(u)
            for p in ((d.get("query") or {}).get("pages") or {}).values():
                ii = (p.get("imageinfo") or [{}])[0]
                if str(ii.get("mime", "")).startswith("image/"):
                    src = ii.get("thumburl") or ii.get("url")
                    if src:
                        urls.append((p.get("title") or query, src))
        except Exception as e:
            print("[gallery] %s" % e)
    if len(urls) < 2:
        for lang in ("ar", "en"):
            try:
                u = ("https://%s.wikipedia.org/w/api.php?action=query&titles=%s&prop=images&imlimit=20"
                     "&format=json&redirects=1" % (lang, urllib.parse.quote(query[:100])))
                d = _wiki_json(u)
                titles = []
                for p in ((d.get("query") or {}).get("pages") or {}).values():
                    for i in (p.get("images") or []):
                        t = i.get("title") or ""
                        if t.lower().endswith((".jpg", ".jpeg", ".png")) and "icon" not in t.lower():
                            titles.append(t)
                if titles:
                    u2 = ("https://commons.wikimedia.org/w/api.php?action=query&titles=%s&prop=imageinfo"
                          "&iiprop=url|mime&iiurlwidth=1400&format=json"
                          % urllib.parse.quote("|".join(titles[:8])))
                    d2 = _wiki_json(u2)
                    for p in ((d2.get("query") or {}).get("pages") or {}).values():
                        ii = (p.get("imageinfo") or [{}])[0]
                        src = ii.get("thumburl") or ii.get("url")
                        if src and str(ii.get("mime", "")).startswith("image/"):
                            urls.append((p.get("title") or query, src))
            except Exception as e:
                print("[gallery2] %s" % e)
    if len(urls) < 3:
        try:
            urls.extend(openverse_photos(query, 6))
        except Exception as e:
            print("[openverse] %s" % e)
    seen = set()
    out = []
    for t, u in urls:
        if not u or u in seen:
            continue
        seen.add(u)
        out.append((_clean_photo_title(t) or query, u))
    return _photo_filter(query, out)


def fetch_photo_url(src):
    try:
        data = http_bytes(src, timeout=60)
        if len(data) > 3000 and data[:2] in (b"\xff\xd8", b"\x89P"):
            return data
    except Exception as e:
        print("[fetchphoto] %s" % e)
    return None



PHOTO_STATE = {}
NEXT_WORDS = ("تانية", "تانيه", "غيرها", "غيرها", "غير", "تاني", "اخرى", "أخرى", "another")


def deliver_photo(cfg, chat_id, img, caption=""):
    if tg_send_photo(cfg, chat_id, img, caption=caption):
        return True
    if tg_send_document(cfg, chat_id, img, "photo.jpg", caption):
        return True
    return False



def photo_subject(cfg, text):
    """بنستخرج اسم الشخص أو المكان بالإنجليزي عشان البحث يلاقيه."""
    try:
        r = ask(cfg, [
            {"role": "system", "content": "Extract the main subject (person, place, or thing) from the user's request. If it is a famous person or place, output its common English name. Output only the name, no quotes, no explanation."},
            {"role": "user", "content": text[:300]},
        ])
        return (r or "").strip().strip('"').replace("\n", " ")[:60]
    except Exception as e:
        print("[subject] %s" % e)
        return ""


def send_photo_for(cfg, chat_id, query, next_one=False):
    """بيجيب صورة حقيقية ويبعتها. next_one يعني صورة تانية لنفس الموضوع."""
    key = str(chat_id)
    st = PHOTO_STATE.get(key) or {}
    if next_one and st.get("list"):
        lst = st["list"]
        idx = (st.get("idx", 0) + 1) % len(lst)
        for step in range(len(lst)):
            i = (idx + step) % len(lst)
            img = fetch_photo_url(lst[i][1])
            if img:
                st["idx"] = i
                PHOTO_STATE[key] = st
                if deliver_photo(cfg, chat_id, img, lst[i][0] or ""):
                    return True
    cands = photo_candidates(cfg, query)
    if cands:
        for i, (t, u) in enumerate(cands[:4]):
            img = fetch_photo_url(u)
            if img:
                PHOTO_STATE[key] = {"query": query, "list": cands, "idx": i}
                if deliver_photo(cfg, chat_id, img, t or ""):
                    return True
    subj = photo_subject(cfg, query)
    if subj and subj != query:
        for t2, u2 in photo_candidates(cfg, subj)[:3]:
            img2 = fetch_photo_url(u2)
            if img2:
                PHOTO_STATE[key] = {"query": subj, "list": photo_candidates(cfg, subj), "idx": 0}
                if deliver_photo(cfg, chat_id, img2, t2 or ""):
                    return True
        title, img = wiki_photo(subj, big=False)
        if not img:
            title, img = web_photo(cfg, subj)
        if img:
            PHOTO_STATE[key] = {"query": subj, "list": [(title, None)], "idx": 0}
            if deliver_photo(cfg, chat_id, img, title or ""):
                return True
    title, img = wiki_photo(query, big=any(w in query for w in QUALITY_WORDS))
    if not img:
        title, img = web_photo(cfg, query)
    if img:
        PHOTO_STATE[key] = {"query": query, "list": [(title, None)], "idx": 0}
        if deliver_photo(cfg, chat_id, img, title or ""):
            return True
    return False


LAST_PHOTO = {}
QUALITY_WORDS = ("جودة", "جوده", "أعلى", "اعلى", "أوضح", "اوضح", "أكبر", "اكبر", "أحسن", "احسن", "دقة", "دقه")


def wiki_photo(query, big=False):
    """بنجيب صورة حقيقية من ويكيبيديا. لو big بنجيب الأصلية بأعلى جودة."""
    import urllib.parse
    for lang in ("ar", "en"):
        try:
            url = ("https://%s.wikipedia.org/w/api.php?action=query&generator=search&gsrsearch=%s&gsrlimit=1"
                   "&prop=pageimages&piprop=thumbnail|original&pithumbsize=1280&format=json&redirects=1"
                   % (lang, urllib.parse.quote(query[:120])))
            req = urllib.request.Request(url, headers={"User-Agent": "FLASH/1.0"})
            d = json.loads(urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "replace"))
            for p in ((d.get("query") or {}).get("pages") or {}).values():
                if big:
                    src = ((p.get("original") or {}).get("source") or (p.get("thumbnail") or {}).get("source"))
                else:
                    src = ((p.get("thumbnail") or {}).get("source") or (p.get("original") or {}).get("source"))
                if src:
                    data = http_bytes(src, timeout=60)
                    if len(data) > 2000:
                        return (p.get("title") or query), data
        except Exception as e:
            print("[wiki] %s" % e)
    return None, None



OG_RE = re.compile(r'<meta[^>]+(?:property|name)=["\'](?:og:image|twitter:image)["\'][^>]+content=["\']([^"\']+)', re.I)


def web_photo(cfg, query):
    """بندور في النت ونجيب أول صورة من نتيجة."""
    key = (cfg.get("TAVILY_API_KEY") or "").strip()
    if not key:
        return None, None
    try:
        data = http_json("https://api.tavily.com/search",
                         {"query": query[:200], "max_results": 3, "search_depth": "basic"},
                         {"Authorization": "Bearer %s" % key}, timeout=45)
    except Exception as e:
        print("[webphoto] %s" % e)
        return None, None
    for r in (data.get("results") or [])[:3]:
        url = r.get("url") or ""
        if not url:
            continue
        try:
            html = http_bytes(url, timeout=30).decode("utf-8", "replace")
        except Exception as e:
            print("[webphoto-get] %s" % e)
            continue
        m = OG_RE.search(html)
        if not m:
            continue
        img_url = m.group(1)
        if img_url.startswith("//"):
            img_url = "https:" + img_url
        if not img_url.startswith("http"):
            continue
        title_l = (r.get("title") or "").lower()
        words = [w for w in query.split() if len(w) > 2]
        if words and not any(w.lower() in title_l or w.lower() in url.lower() for w in words):
            continue
        try:
            data2 = http_bytes(img_url, timeout=45)
            if len(data2) > 3000 and data2[:2] in (b"\xff\xd8", b"\x89P"):
                return (r.get("title") or query), data2
        except Exception as e:
            print("[webphoto-img] %s" % e)
    return None, None


PHOTO_WORDS = ("صورة حقيقية", "صوره حقيقيه", "صورة حقيقيه", "صورة من النت", "صوره من النت", "صورة من نت")


def wants_image(text):
    t = text.lower()
    return any(w in t for w in DRAW_WORDS)


def live_context(cfg, text, chat_id=None):
    """بنجهز معلومات حية حسب اللي المستخدم بيسأل عنه."""
    out = [time_line()]
    t = text.lower()
    try:
        if any(k in t for k in ("مواقيت", "الصلاة", "الصلاه", "صلاة", "الفجر", "المغرب", "العشاء", "العشا")):
            out.append(prayer_line())
    except Exception as e:
        print("[prayer] %s" % e)
    try:
        if any(k in t for k in ("الجو", "الطقس", "درجة الحرارة", "درجه الحراره", "مطر")):
            out.append(weather_line())
    except Exception as e:
        print("[weather] %s" % e)
    searched = False
    try:
        if needs_search(text):
            w = web_search(cfg, text)
            if w:
                out.append(w)
                searched = True
    except Exception as e:
        print("[search] %s" % e)
    try:
        if any(k in t for k in PLACE_TRIGGERS):
            pl = place_line(text)
            if pl:
                out.append(pl)
            elif not searched:
                out.append("بحثت في الخرايط عن المكان ده وملقتش نتايج. قول للمستخدم إنك مش لاقيه ومتألفش اسم حي أو عنوان.")
            else:
                out.append("الخرايط مفيهاش المكان ده، بس فيه نتايج بحث في النت فوق — استخدمها هي.")
    except Exception as e:
        print("[place] %s" % e)
    try:
        if chat_id and any(k in t for k in ("فكرني", "فاكر", "تذكير", "منبه", "محفوظ", "حفظت", "ملاحظات", "افتكر")):
            notes = ex_rows(chat_id=chat_id, kind="note", limit=15)
            if notes:
                out.append("الحاجات المحفوظة عندك:\n" + "\n".join("- " + r[3] for r in notes))
            rems = ex_rows(chat_id=chat_id, kind="reminder", limit=10)
            if rems:
                lines = ["- %s الساعة %s" % (r[3], ar_time(r[4])) for r in rems]
                out.append("التذكيرات القادمة:\n" + "\n".join(lines))
    except Exception as e:
        print("[notes] %s" % e)
    try:
        if any(k in t for k in YT_TRIGGERS):
            q = yt_query_from(text)
            y = yt_search(q)
            if y:
                out.append("نتايج بحث يوتيوب عن \"%s\" (ابعت اللينكات زي ما هي):\n%s" % (q, y))
    except Exception as e:
        print("[yt] %s" % e)
    try:
        if any(k in t for k in ("الدولار", "الدهب", "الذهب", "العملات", "الجنيه مقابل")):
            m = money_line()
            if m:
                out.append(m)
    except Exception as e:
        print("[money] %s" % e)
    return "\n".join(out)




def recent_chats(limit=20):
    q = "SELECT DISTINCT chat_id FROM messages ORDER BY chat_id"
    if USE_PG:
        con = pg_conn()
        try:
            cur = con.cursor()
            cur.execute("SELECT chat_id, max(ts) AS m FROM messages GROUP BY chat_id ORDER BY m DESC LIMIT %s" % int(limit))
            return [r[0] for r in cur.fetchall()]
        finally:
            con.close()
    con = sqlite3.connect(DB_FILE)
    try:
        rows = con.execute("SELECT chat_id, max(ts) AS m FROM messages GROUP BY chat_id ORDER BY m DESC LIMIT ?",
                           (int(limit),)).fetchall()
        return [r[0] for r in rows]
    finally:
        con.close()



def ar_time(epoch):
    from datetime import datetime
    d = datetime.fromtimestamp(epoch, now_local().tzinfo)
    h = d.hour % 12 or 12
    return "%d:%02d %s" % (h, d.minute, "ص" if d.hour < 12 else "م")


def news_line(cfg, query="أهم أخبار مصر النهاردة", n=4):
    """أخبار النهاردة بس، من غير لينكات."""
    items = []
    key = (cfg.get("SERPER_API_KEY") or "").strip()
    if key:
        try:
            d = http_json("https://google.serper.dev/news",
                          {"q": query[:120], "num": int(n), "tbs": "qdr:d"},
                          {"X-API-KEY": key}, timeout=45)
            for r in (d.get("news") or [])[:n]:
                t = " ".join((r.get("title") or "").split())
                src = " ".join((r.get("source") or "").split())
                if t:
                    items.append((t[:140], src))
        except Exception as e:
            print("[news] %s" % e)
    if not items:
        try:
            k2 = (cfg.get("TAVILY_API_KEY") or "").strip()
            if k2:
                d = http_json("https://api.tavily.com/search",
                              {"query": query, "max_results": int(n), "search_depth": "basic",
                               "topic": "news", "days": 2},
                              {"Authorization": "Bearer %s" % k2}, timeout=45)
                for r in (d.get("results") or [])[:n]:
                    t = " ".join((r.get("title") or "").split())
                    if t:
                        items.append((t[:140], ""))
        except Exception as e:
            print("[news] %s" % e)
    if not items:
        return ""
    out = ["أهم أخبار النهاردة:"]
    for i, (t, src) in enumerate(items, 1):
        out.append("%d. %s%s" % (i, t, (" — " + src) if src else ""))
    return "\n".join(out)


def morning_digest(cfg):
    parts = ["صباح الخير ☀️", time_line()]
    try:
        parts.append(prayer_line())
    except Exception as e:
        print("[digest-prayer] %s" % e)
    try:
        parts.append(weather_line())
    except Exception as e:
        print("[digest-weather] %s" % e)
    try:
        w = news_line(cfg, "أهم أخبار مصر النهاردة", n=4)
        if w:
            parts.append(w)
    except Exception as e:
        print("[digest-news] %s" % e)
    return "\n\n".join(parts)


def reminder_loop(cfg):
    last_digest = [""]
    while True:
        try:
            now = int(time.time())
            for row in ex_rows(due_before=now, limit=20):
                rid, chat_id, kind, content, due_at = row
                try:
                    send(cfg, chat_id, "⏰ تذكير: " + content)
                except Exception as e:
                    print("[remind-send] %s" % e)
                ex_done(rid)
        except Exception as e:
            print("[remind] %s" % e)
        try:
            d = now_local()
            day = d.strftime("%Y-%m-%d")
            if d.hour == 8 and d.minute < 6 and last_digest[0] != day:
                last_digest[0] = day
                for chat_id in recent_chats():
                    try:
                        send(cfg, chat_id, morning_digest(cfg))
                    except Exception as e:
                        print("[digest-send] %s" % e)
        except Exception as e:
            print("[digest] %s" % e)
        time.sleep(20)



def is_degenerate(reply, prev):
    r = (reply or "").strip()
    if len(r) < 2:
        return True
    if prev and r == prev.strip():
        return True
    if r in ("بعت صورة", "[بعت صورة]", "بعت الصورة"):
        return True
    if len(r) < 80 and ("مساعدك الشخصي" in r or "FLASH،" in r):
        return True
    return False



def extract_document(data, filename, mime):
    """بنطلع نص من الملفات: PDF و DOCX و XLSX و النصوص، والصور بنرجعها كصورة."""
    import io
    name = (filename or "").lower()
    mime = (mime or "").lower()
    if mime.startswith("image/") or name.endswith((".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp")):
        return "image", ""
    if mime == "application/pdf" or name.endswith(".pdf"):
        try:
            from pypdf import PdfReader
            r = PdfReader(io.BytesIO(data))
            out = []
            for page in r.pages[:40]:
                try:
                    out.append(page.extract_text() or "")
                except Exception:
                    pass
            return "text", "\n".join(out)[:30000]
        except Exception as e:
            print("[pdf] %s" % e)
            return "text", ""
    if name.endswith(".docx"):
        try:
            import docx
            d = docx.Document(io.BytesIO(data))
            parts = [p.text for p in d.paragraphs]
            for t in d.tables:
                for row in t.rows:
                    parts.append(" | ".join(c.text for c in row.cells))
            return "text", "\n".join(parts)[:30000]
        except Exception as e:
            print("[docx] %s" % e)
            return "text", ""
    if name.endswith((".xlsx", ".xlsm")):
        try:
            import openpyxl
            wb = openpyxl.load_workbook(io.BytesIO(data), data_only=True)
            parts = []
            for ws in wb.worksheets[:5]:
                parts.append("### " + str(ws.title))
                for row in ws.iter_rows(values_only=True):
                    parts.append(" | ".join("" if c is None else str(c) for c in row))
            return "text", "\n".join(parts)[:30000]
        except Exception as e:
            print("[xlsx] %s" % e)
            return "text", ""
    if mime.startswith("text/") or name.endswith((".txt", ".md", ".csv", ".json", ".py", ".log")):
        try:
            return "text", data.decode("utf-8", "replace")[:30000]
        except Exception:
            return "text", ""
    return "other", ""


# ---------- الألعاب ----------

GAME_MENU = (
    "أنا جاهز، اختار لعبة واكتب اسمها:\n"
    "1. تخمين رقم\n"
    "2. حجرة ورقة مقص\n"
    "3. فزورة\n"
    "4. أسئلة ثقافة\n"
    "5. حروف مبعثرة\n"
    "6. إكس أو\n"
    "7. صح ولا غلط"
)

RIDDLES = [
    ("حاجة كل ما تاخد منها تكبر، إيه هي؟", ["حفرة", "الحفرة", "حفره"]),
    ("له أسنان ومش بيعض، إيه هو؟", ["مشط", "المشط"]),
    ("بيتكلم من غير لسان، إيه هو؟", ["صدى", "الصدى"]),
    ("بيجري وملوش رجلين، إيه هو؟", ["مية", "المية", "ماء", "الماء", "مياه"]),
    ("كل ما تقرب منه يبعد، إيه هو؟", ["أفق", "الأفق", "افق"]),
    ("بيطير من غير جناح، إيه هو؟", ["وقت", "الوقت"]),
    ("ابن أمك وأبوك ومش أخوك، مين؟", ["انت", "أنت", "انا", "أنا"]),
    ("له عين واحدة ومش بيشوف، إيه هو؟", ["ابرة", "الإبرة", "ابره"]),
    ("بيشيل حاجات وهو معاك في جيبك، إيه هو؟", ["شنطة", "الشنطة", "محفظة", "المحفظة"]),
    ("بيبان في السما بالليل وبيختفي في النهار، إيه هو؟", ["نجوم", "النجوم", "نجمة", "النجمة", "قمر", "القمر"]),
]

QUIZ = [
    ("إيه عاصمة مصر؟", ["القاهرة", "القاهره"]),
    ("كم عدد أيام السنة الكبيسة؟", ["366"]),
    ("إيه أكبر كوكب في المجموعة الشمسية؟", ["المشتري", "مشتري"]),
    ("كم عدد حروف اللغة العربية؟", ["28", "٢٨"]),
    ("في أي قارة تقع مصر؟", ["افريقيا", "أفريقيا", "أفريقيا"]),
    ("إيه رمز عنصر الأكسجين الكيميائي؟", ["o", "او", "أو"]),
    ("كم عدد لاعيبة فريق كرة القدم في الملعب؟", ["11", "١١"]),
    ("إيه أسرع حيوان بري؟", ["الفهد", "فهد", "الشيتا"]),
    ("مين أول واحد مشى على القمر؟", ["نيل ارمسترونج", "نيل أرمسترونج", "ارمسترونج", "أرمسترونج"]),
    ("إيه أكبر دولة عربية من حيث المساحة؟", ["الجزائر", "جزائر"]),
    ("إيه الحيوان اللي بيتلقب بسفينة الصحراء؟", ["الجمل", "جمل"]),
    ("كم دقيقة في الساعة الواحدة؟", ["60", "٦٠"]),
    ("إيه أطول نهر في العالم؟", ["النيل", "نيل"]),
    ("كم عدد أضلاع المثلث؟", ["3", "٣"]),
    ("إيه العضو اللي بيضخ الدم في الجسم؟", ["القلب", "قلب"]),
]

TRUTHS = [
    ("القاهرة عاصمة مصر.", "صح"),
    ("الشمس بتشرق من الغرب.", "غلط"),
    ("الماء بيتجمد عند صفر درجة مئوية.", "صح"),
    ("أكبر كوكب في المجموعة الشمسية هو الأرض.", "غلط"),
    ("الجمل بيعيش في الصحراء.", "صح"),
    ("الحصان عنده خمس رجلين.", "غلط"),
    ("مصر موجودة في قارة أفريقيا.", "صح"),
    ("القمر بيطلع في النهار بس.", "غلط"),
    ("الأسد من الحيوانات اللاحمة.", "صح"),
    ("الطماطم من الفواكه علمياً.", "صح"),
]

WORDS = ["مدرسة", "كمبيوتر", "تليفون", "قهوة", "كتاب", "نافذة", "سيارة", "مفتاح",
         "شمس", "بحر", "قلم", "طاولة", "ليمون", "شارع", "مكتبة", "ساعة"]

XO_LINES = ((0,1,2),(3,4,5),(6,7,8),(0,3,6),(1,4,7),(2,5,8),(0,4,8),(2,4,6))

def _norm_cmd(t):
    """بنوحّد الحروف والحركات عشان نفهم أي طريقة كتابة."""
    t = (t or "").lower()
    t = re.sub(r"[\u064B-\u0652\u0670\u0640]", "", t)
    t = (t.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا").replace("ة", "ه")
          .replace("ى", "ي").replace("ؤ", "و").replace("ئ", "ي"))
    return " ".join(t.split())


GAME_STARTS = {
    "guess": ("تخمين رقم", "خمن رقم", "خمن الرقم", "خمنلي رقم", "رقم سري", "خمن", "تخمين",
              "guess", "لعيبة رقم"),
    "rps": ("حجرة ورقة مقص", "حجر ورقه مقص", "حجرة ورقة", "حجر ورقة", "حجر ورقه",
            "ورقة مقص", "ورقه مقص", "حجرة ورقه", "rock paper", "rps"),
    "riddle": ("فزورة", "فزوره", "فوازير", "لغز", "الغاز", "ألغاز", "حزورة", "حزوره",
               "احزر", "riddle"),
    "quiz": ("اسئلة ثقافة", "أسئلة ثقافة", "اسئله ثقافه", "كويز", "quiz", "مسابقة", "مسابقه",
             "اسئلة عامة", "أسئلة عامة"),
    "scramble": ("حروف مبعثرة", "حروف مبعتره", "كلمة مبعثرة", "كلمه مبعتره", "خمن الكلمة",
                 "كلمة مقلوبة", "كلمه مقلوبه", "scramble"),
    "xo": ("اكس او", "إكس أو", "اكس أو", "xo", "تيك تاك تو", "اكس", "إكس"),
    "tf": ("صح ولا غلط", "صح وغلط", "صح او غلط", "صح أو غلط", "صح وخطا", "صح ولا خطا",
           "صح وخطأ", "true false"),
}
GAME_MENU_WORDS = ("العب معايا", "العاب", "ألعاب", "الالعاب", "الألعاب", "العب", "لعبة",
                   "لعبه", "نلعب", "عايز العب", "عاوز العب", "هات لعبة", "هات لعبه",
                   "قايمة الالعاب", "قائمة الألعاب", "play", "game")
GAME_END_WORDS = ("خلص", "بطل", "بطّل", "بطلنا", "كفاية", "كفايه", "سيبه", "سيبها",
                  "قفل اللعبة", "قفل اللعبه", "انهي اللعبة", "أنهي اللعبة", "اسحب", "بلاش")


GAME_STARTS_N = {k: tuple(_norm_cmd(w) for w in v) for k, v in GAME_STARTS.items()}
GAME_MENU_N = tuple(_norm_cmd(w) for w in GAME_MENU_WORDS)
GAME_END_N = tuple(_norm_cmd(w) for w in GAME_END_WORDS)


def _norm_ans(s):
    s = (s or "").strip().lower()
    s = re.sub(r"[^\w\u0600-\u06FF]+", "", s)
    s = (s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
          .replace("ة", "ه").replace("ى", "ي").replace("ؤ", "و").replace("ئ", "ي"))
    if s.startswith("ال") and len(s) > 3:
        s = s[2:]
    return s


def _digits(s):
    tr = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
    s = (s or "").translate(tr)
    m = re.search(r"\d+", s)
    return int(m.group(0)) if m else None


def game_get(chat_id):
    try:
        rows = ex_rows(chat_id=chat_id, kind="game", limit=5)
    except Exception as e:
        print("[game] %s" % e)
        return None, None
    if not rows:
        return None, None
    row = rows[-1]
    try:
        return row[0], json.loads(row[3])
    except Exception:
        return row[0], None


def game_save(chat_id, row_id, st):
    try:
        if row_id:
            ex_done(row_id)
        ex_add(chat_id, "game", json.dumps(st, ensure_ascii=False), 0)
    except Exception as e:
        print("[game] %s" % e)


def game_stop(chat_id, row_id):
    try:
        if row_id:
            ex_done(row_id)
    except Exception as e:
        print("[game] %s" % e)


XO_EMPTY = ("1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣")


def _xo_show(board):
    cells = []
    for i, c in enumerate(board):
        if c == "X":
            cells.append("❌")
        elif c == "O":
            cells.append("⭕")
        else:
            cells.append(XO_EMPTY[i])
    return "\n".join("  ".join(cells[i:i + 3]) for i in (0, 3, 6))


def _xo_winner(board):
    for a, b, c in XO_LINES:
        if board[a] and board[a] == board[b] == board[c]:
            return board[a]
    return ""


def _xo_bot(board):
    for mark in ("O", "X"):
        for a, b, c in XO_LINES:
            line = [board[a], board[b], board[c]]
            if line.count(mark) == 2 and line.count("") == 1:
                return a if board[a] == "" else (b if board[b] == "" else c)
    if board[4] == "":
        return 4
    free = [i for i in range(9) if board[i] == ""]
    return random.choice(free) if free else None


def _scramble(w):
    letters = list(w)
    for _ in range(6):
        random.shuffle(letters)
        if "".join(letters) != w:
            break
    return " ".join(letters)


LUDO_SAFE = {0, 8, 13, 21, 26, 34, 39, 47}
LUDO_START = {"X": 0, "O": 26}
LUDO_MARK = {"X": "❌", "O": "⭕"}


def _ludo_abs(mark, pos):
    return (LUDO_START[mark] + pos) % 52


def _ludo_show(st):
    lines = []
    for k, p in (st.get("players") or {}).items():
        cells = []
        for i, t in enumerate(p["tokens"], 1):
            if t == -1:
                cells.append("قطعة %d: البيت" % i)
            elif t >= 52:
                cells.append("قطعة %d: خلصت ✅" % i)
            else:
                cells.append("قطعة %d: خانة %d" % (i, t))
        lines.append("%s %s" % (LUDO_MARK.get(p["mark"], ""), p["name"]))
        lines.append(" | ".join(cells))
    return "\n".join(lines)


def _ludo_player(st, mark):
    for k, p in (st.get("players") or {}).items():
        if p.get("mark") == mark:
            return p
    return None


def _ludo_moves(st, mark):
    p = _ludo_player(st, mark) or {}
    d = int(st.get("dice") or 0)
    out = []
    for i, t in enumerate(p.get("tokens") or []):
        if t >= 52:
            continue
        if t == -1:
            if d == 6:
                out.append(i)
        elif t + d <= 52:
            out.append(i)
    return out


def _ludo_apply(st, mark, i):
    p = _ludo_player(st, mark)
    d = int(st.get("dice") or 0)
    t = p["tokens"][i]
    new = 0 if t == -1 else t + d
    p["tokens"][i] = new
    captured = False
    if 0 <= new < 52:
        cell = _ludo_abs(mark, new)
        if cell not in LUDO_SAFE:
            for q in (st.get("players") or {}).values():
                if q.get("mark") == mark:
                    continue
                for j, t2 in enumerate(q["tokens"]):
                    if 0 <= t2 < 52 and _ludo_abs(q["mark"], t2) == cell:
                        q["tokens"][j] = -1
                        captured = True
    return new, captured


def _ludo_next(st):
    order = [p["mark"] for p in (st.get("players") or {}).values()]
    cur = st.get("turn")
    if cur in order:
        st["turn"] = order[(order.index(cur) + 1) % len(order)]
    else:
        st["turn"] = order[0] if order else "X"


def _ludo_won(st, mark):
    p = _ludo_player(st, mark)
    return bool(p) and all(t >= 52 for t in p["tokens"])


def game_new(chat_id, row_id, kind):
    if kind == "guess":
        st = {"kind": "guess", "secret": random.randint(1, 100), "tries": 0}
        game_save(chat_id, row_id, st)
        return "اخترت رقم من 1 لـ 100. خمّن أول تخمين 👇"
    if kind == "rps":
        game_save(chat_id, row_id, {"kind": "rps", "w": 0, "l": 0, "d": 0})
        return "يلا، قولي حجرة ولا ورقة ولا مقص."
    if kind == "riddle":
        i = random.randrange(len(RIDDLES))
        game_save(chat_id, row_id, {"kind": "riddle", "i": i})
        return "فزورة:\n" + RIDDLES[i][0]
    if kind == "quiz":
        order = random.sample(range(len(QUIZ)), min(5, len(QUIZ)))
        st = {"kind": "quiz", "order": order, "i": 0, "score": 0}
        game_save(chat_id, row_id, st)
        return "أسئلة ثقافة، 5 أسئلة والنتيجة في الآخر.\n\nالسؤال 1: " + QUIZ[order[0]][0]
    if kind == "scramble":
        w = random.choice(WORDS)
        game_save(chat_id, row_id, {"kind": "scramble", "word": w, "tries": 0})
        return "خمّن الكلمة:\n" + _scramble(w)
    if kind == "xo":
        board = [""] * 9
        game_save(chat_id, row_id, {"kind": "xo", "board": board})
        return "إكس أو، انت X وأنا O. اختار رقم من 1 لـ 9:\n\n" + _xo_show(board)
    if kind == "ludo":
        st = {"kind": "ludo", "players": {}, "turn": "X", "dice": 0}
        game_save(chat_id, row_id, st)
        return ("لودو 🎲 كل واحد عنده 4 قطع، ومحتاج 6 عشان تخرج القطعة.\n"
                "اللي بدأ هو ❌ والتاني ⭕.\n"
                "اكتب \"ارمي\" عشان ترمي الزهر، وبعدها \"حرك 2\" عشان تحرك القطعة رقم 2.\n"
                "فيه خانات أمان اللي واقف عليها مش بيرجع.")
    if kind == "tf":
        order = random.sample(range(len(TRUTHS)), min(5, len(TRUTHS)))
        st = {"kind": "tf", "order": order, "i": 0, "score": 0}
        game_save(chat_id, row_id, st)
        return "صح ولا غلط، 5 جمل.\n\n1. " + TRUTHS[order[0]][0]
    return None


def game_move(chat_id, row_id, st, t, uid=0, name=""):
    kind = st.get("kind")
    low = t.lower()

    if kind == "guess":
        n = _digits(t)
        if n is None:
            return None
        st["tries"] = int(st.get("tries", 0)) + 1
        secret = int(st["secret"])
        if n == secret:
            game_stop(chat_id, row_id)
            return "صح! الرقم %d، وخمّنت %d مرة 👏\n\nعايز تلعب تاني؟ اكتب \"العب معايا\"." % (n, st["tries"])
        game_save(chat_id, row_id, st)
        return ("أكبر من كده 👆" if n < secret else "أصغر من كده 👇") + "\n(محاولة %d)" % st["tries"]

    if kind == "rps":
        pick = None
        if any(w in low for w in ("حجرة", "حجر", "rock")):
            pick = "حجرة"
        elif any(w in low for w in ("ورقة", "ورقه", "paper")):
            pick = "ورقة"
        elif any(w in low for w in ("مقص", "scissors")):
            pick = "مقص"
        if not pick:
            return None
        bot = random.choice(["حجرة", "ورقة", "مقص"])
        if pick == bot:
            st["d"] = int(st.get("d", 0)) + 1
            res = "تعادل"
        elif (pick, bot) in (("حجرة", "مقص"), ("ورقة", "حجرة"), ("مقص", "ورقة")):
            st["w"] = int(st.get("w", 0)) + 1
            res = "كسبت"
        else:
            st["l"] = int(st.get("l", 0)) + 1
            res = "أنا كسبت"
        game_save(chat_id, row_id, st)
        return ("أنا اخترت %s وانت %s — %s\nالنتيجة: كسبت %d، خسرت %d، تعادل %d"
                % (bot, pick, res, st.get("w", 0), st.get("l", 0), st.get("d", 0)))

    if kind in ("riddle", "quiz", "tf", "scramble"):
        if len(t) > 60 or "؟" in t or "?" in t:
            return None

    if kind == "riddle":
        i = int(st.get("i", 0))
        q, answers = RIDDLES[i % len(RIDDLES)]
        if _norm_ans(t) in [_norm_ans(a) for a in answers]:
            head = "صح! 👏"
        else:
            head = "لأ، الإجابة: " + answers[0]
        j = random.randrange(len(RIDDLES))
        game_save(chat_id, row_id, {"kind": "riddle", "i": j})
        return head + "\n\nفزورة تانية:\n" + RIDDLES[j][0]

    if kind == "quiz":
        order = st.get("order") or []
        i = int(st.get("i", 0))
        if i >= len(order):
            game_stop(chat_id, row_id)
            return "خلصت الأسئلة. اكتب \"العب معايا\" لو عايز تلعب تاني."
        q, answers = QUIZ[order[i]]
        ok = _norm_ans(t) in [_norm_ans(a) for a in answers]
        if ok:
            st["score"] = int(st.get("score", 0)) + 1
        st["i"] = i + 1
        head = ("صح ✅ " if ok else "لأ، الإجابة: " + answers[0] + " ") + "— " + q
        if st["i"] >= len(order):
            game_stop(chat_id, row_id)
            return head + "\n\nخلصت! نتيجتك %d من %d." % (st.get("score", 0), len(order))
        game_save(chat_id, row_id, st)
        return head + "\n\nالسؤال %d: %s" % (st["i"] + 1, QUIZ[order[st["i"]]][0])

    if kind == "tf":
        order = st.get("order") or []
        i = int(st.get("i", 0))
        if i >= len(order):
            game_stop(chat_id, row_id)
            return "خلصنا. اكتب \"العب معايا\" لو عايز تلعب تاني."
        stmt, right = TRUTHS[order[i]]
        ans = None
        if any(w in low for w in ("صح", "true", "ايوه", "أيوه", "اه")):
            ans = "صح"
        elif any(w in low for w in ("غلط", "false", "لا")):
            ans = "غلط"
        if not ans:
            return None
        ok = ans == right
        if ok:
            st["score"] = int(st.get("score", 0)) + 1
        st["i"] = i + 1
        head = ("صح ✅" if ok else "لأ ❌") + " — الجملة " + right
        if st["i"] >= len(order):
            game_stop(chat_id, row_id)
            return head + "\n\nخلصت! نتيجتك %d من %d." % (st.get("score", 0), len(order))
        game_save(chat_id, row_id, st)
        return head + "\n\n%d. %s" % (st["i"] + 1, TRUTHS[order[st["i"]]][0])

    if kind == "scramble":
        w = st.get("word") or random.choice(WORDS)
        if _norm_ans(t) == _norm_ans(w):
            nw = random.choice(WORDS)
            game_save(chat_id, row_id, {"kind": "scramble", "word": nw, "tries": 0})
            return "صح! 👏\n\nكلمة تانية:\n" + _scramble(nw)
        st["tries"] = int(st.get("tries", 0)) + 1
        if st["tries"] >= 3:
            nw = random.choice(WORDS)
            game_save(chat_id, row_id, {"kind": "scramble", "word": nw, "tries": 0})
            return "الكلمة كانت: %s\n\nجرب دي:\n%s" % (w, _scramble(nw))
        game_save(chat_id, row_id, st)
        return "لأ، جرب تاني. أول حرف: " + w[0]

    if kind == "ludo":
        low_t = _norm_cmd(t)
        players = st.get("players") or {}
        key = str(uid)
        if key not in players:
            if len(players) >= 2:
                return "الماتش بين اتنين بس."
            players[key] = {"name": name or "لاعب", "mark": "X" if not players else "O",
                            "tokens": [-1, -1, -1, -1]}
            st["players"] = players
            if len(players) == 1:
                st["turn"] = players[key]["mark"]
            game_save(chat_id, row_id, st)
        mark = players[key]["mark"]
        if st.get("turn") != mark:
            cur = [p["name"] for p in players.values() if p["mark"] == st.get("turn")]
            return "مش دورك، دور " + (cur[0] if cur else "التاني") + "."
        if any(w in low_t for w in ("ارمي", "زهر", "الزهر", "رمي", "roll", "ارمى")):
            if st.get("dice"):
                return "انت لسه مرميتش حركتك. قولي \"حرك\" ورقم القطعة."
            dice = random.randint(1, 6)
            st["dice"] = dice
            moves = _ludo_moves(st, mark)
            if not moves:
                st["dice"] = 0
                _ludo_next(st)
                game_save(chat_id, row_id, st)
                nxt = [p["name"] for p in players.values() if p["mark"] == st["turn"]]
                return "الزهر طلع %d ومفيش حركة ممكنة.\nدور %s" % (dice, nxt[0] if nxt else "التاني")
            if len(moves) == 1:
                new, cap = _ludo_apply(st, mark, moves[0])
                extra = dice == 6 or cap
                st["dice"] = 0
                if not extra:
                    _ludo_next(st)
                game_save(chat_id, row_id, st)
                msg = "الزهر %d → حركت قطعة %d." % (dice, moves[0] + 1)
                if cap:
                    msg += "\nوأكلت قطعة الخصم ورجّعتها البيت 🔥"
                if _ludo_won(st, mark):
                    game_stop(chat_id, row_id)
                    return msg + "\n\n" + players[key]["name"] + " كسب اللعبة 🏆"
                if extra:
                    return msg + "\nعندك دور تاني، ارمي تاني."
                nxt = [p["name"] for p in players.values() if p["mark"] == st["turn"]]
                return msg + "\n\n" + _ludo_show(st) + "\n\nدور " + (nxt[0] if nxt else "التاني")
            game_save(chat_id, row_id, st)
            return ("الزهر %d. تحرك أنهي قطعة؟ اكتب \"حرك\" ورقمها: %s"
                    % (dice, "، ".join(str(m + 1) for m in moves)))
        if "حرك" in low_t or low_t.isdigit() or _digits(low_t) is not None:
            if not st.get("dice"):
                return "ارمي الزهر الأول: اكتب \"ارمي\"."
            n = _digits(low_t)
            if n is None:
                return "قولي رقم القطعة: حرك 2"
            i = n - 1
            if not 0 <= i <= 3:
                return "القطع من 1 لـ 4."
            moves = _ludo_moves(st, mark)
            if i not in moves:
                return "القطعة دي مش بتحرك دلوقتي. المتاح: " + "، ".join(str(m + 1) for m in moves)
            dice = int(st["dice"])
            new, cap = _ludo_apply(st, mark, i)
            extra = dice == 6 or cap
            st["dice"] = 0
            if not extra:
                _ludo_next(st)
            game_save(chat_id, row_id, st)
            msg = "الزهر %d → القطعة %d بقت في خانة %d." % (dice, i + 1, new)
            if cap:
                msg += "\nوأكلت قطعة الخصم ورجّعتها البيت 🔥"
            if _ludo_won(st, mark):
                game_stop(chat_id, row_id)
                return msg + "\n\n" + players[key]["name"] + " كسب اللعبة 🏆"
            if extra:
                return msg + "\nعندك دور تاني، ارمي تاني."
            nxt = [p["name"] for p in players.values() if p["mark"] == st["turn"]]
            return msg + "\n\n" + _ludo_show(st) + "\n\nدور " + (nxt[0] if nxt else "التاني")
        if any(w in low_t for w in ("الحاله", "فين", "الوضع", "الشبكه")):
            return _ludo_show(st)
        return None

    if kind == "grp_xo":
        board0 = st.get("board") or [""] * 9
        if any(w in _norm_cmd(t) for w in ("دور مين", "مين دوره", "مين دوري", "تاني مين")):
            players0 = st.get("players") or {}
            nxt0 = [p["name"] for p in players0.values() if p["mark"] == st.get("turn", "X")]
            return _xo_show(board0) + "\n\nدور " + (nxt0[0] if nxt0 else "اللاعب التاني")
        n = _digits(t)
        if n is None:
            return None
        board = st.get("board") or [""] * 9
        players = st.get("players") or {}
        key = str(uid)
        if key not in players:
            if len(players) >= 2:
                return "الماتش بين اتنين بس."
            players[key] = {"mark": "X" if not players else "O", "name": name or "لاعب"}
            st["players"] = players
        mark = players[key]["mark"]
        if st.get("turn", "X") != mark:
            return "مش دورك، مستني التاني."
        if not 1 <= n <= 9:
            return "اختار رقم من 1 لـ 9."
        if board[n - 1]:
            return "الخانة دي معمولة، اختار غيرها."
        board[n - 1] = mark
        st["board"] = board
        win = _xo_winner(board)
        if win:
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\n%s كسب! 🎉" % players[key]["name"]
        if "" not in board:
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\nتعادل."
        st["turn"] = "O" if mark == "X" else "X"
        game_save(chat_id, row_id, st)
        nxt = [p["name"] for p in players.values() if p["mark"] == st["turn"]]
        who = nxt[0] if nxt else "اللاعب التاني"
        return _xo_show(board) + "\n\nدور " + who

    if kind == "xo":
        board = st.get("board") or [""] * 9
        n = _digits(t)
        if n is None:
            return None
        if not 1 <= n <= 9:
            return "اختار رقم من 1 لـ 9."
        if board[n - 1]:
            return "الخانة دي معمولة، اختار غيرها."
        board[n - 1] = "X"
        if _xo_winner(board) == "X":
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\nكسبت! 👏"
        if "" not in board:
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\nتعادل."
        b = _xo_bot(board)
        if b is not None:
            board[b] = "O"
        st["board"] = board
        if _xo_winner(board) == "O":
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\nأنا كسبت 😄 اكتب \"العب معايا\" للتاني."
        if "" not in board:
            game_stop(chat_id, row_id)
            return _xo_show(board) + "\n\nتعادل."
        game_save(chat_id, row_id, st)
        return _xo_show(board) + "\n\nدورك."

    return None


def grps_final(st):
    """النتيجة النهائية لما حد يقول خلاص."""
    items = list((st.get("players") or {}).items())
    if len(items) < 2:
        return "لسه محدش لعب."
    (k1, p1), (k2, p2) = items[0], items[1]
    sc = st.get("score") or {}
    s1, s2 = int(sc.get(k1, 0)), int(sc.get(k2, 0))
    out = ["النتيجة النهائية:", "%s: %d" % (p1["name"], s1), "%s: %d" % (p2["name"], s2)]
    if s1 > s2:
        out.append("%s كسب الماتش 🏆" % p1["name"])
    elif s2 > s1:
        out.append("%s كسب الماتش 🏆" % p2["name"])
    else:
        out.append("تعادل 🤝")
    return "\n".join(out)


def grps_round(st):
    """بنحسب الجولة ونرجّع النص وهل الماتش خلص."""
    items = list((st.get("players") or {}).items())
    if len(items) < 2:
        return "مستني اللاعب التاني.", True
    (k1, p1), (k2, p2) = items[0], items[1]
    beat = {("حجرة", "مقص"), ("ورقة", "حجرة"), ("مقص", "ورقة")}
    if p1["choice"] == p2["choice"]:
        winner = None
    elif (p1["choice"], p2["choice"]) in beat:
        winner = k1
    else:
        winner = k2
    score = st.get("score") or {}
    if winner:
        score[winner] = int(score.get(winner, 0)) + 1
    st["score"] = score
    rnd = int(st.get("round", 1))
    total = int(st.get("rounds", 0) or 0)
    lines = ["%s: %s" % (p1["name"], p1["choice"]),
             "%s: %s" % (p2["name"], p2["choice"])]
    if winner is None:
        lines.append("تعادل 🤝")
    else:
        lines.append((st["players"][winner]["name"] or "لاعب") + " كسب الجولة 🎉")
    s1, s2 = int(score.get(k1, 0)), int(score.get(k2, 0))
    lines.append("النتيجة: %s %d — %d %s" % (p1["name"], s1, s2, p2["name"]))
    if total and rnd >= total:
        if s1 > s2:
            lines.append("الفايز في الماتش: %s 🏆" % p1["name"])
        elif s2 > s1:
            lines.append("الفايز في الماتش: %s 🏆" % p2["name"])
        else:
            lines.append("الماتش تعادل.")
        return "\n".join(lines), True
    st["round"] = rnd + 1
    for k in st["players"]:
        st["players"][k]["choice"] = ""
    lines.append("")
    lines.append("الجولة الجاية — ابعتوا اختياراتكم في الخاص. ولو خلاص، اكتبوا في الجروب: النتيجة.")
    return "\n".join(lines), False


def grps_submit(uid, name, choice):
    """بنستقبل اختيار اللاعب في الخاص ونحفظه في لعبة الجروب."""
    try:
        rows = ex_rows(kind="game", limit=100)
    except Exception as e:
        print("[grps] %s" % e)
        return None
    for r in reversed(rows):
        try:
            st = json.loads(r[3])
        except Exception:
            continue
        if st.get("kind") != "grps_rps":
            continue
        players = st.get("players") or {}
        key = str(uid)
        if key in players:
            players[key] = {"name": name, "choice": choice}
        elif len(players) < 2:
            players[key] = {"name": name, "choice": choice}
        else:
            continue
        st["players"] = players
        gid = r[1]
        try:
            ex_done(r[0])
        except Exception as e:
            print("[grps] %s" % e)
        if len(players) >= 2 and all((v.get("choice") or "") for v in players.values()):
            text, done = grps_round(st)
            if not done:
                try:
                    ex_add(gid, "game", json.dumps(st, ensure_ascii=False), 0)
                except Exception as e:
                    print("[grps] %s" % e)
            return ("done", gid, text)
        try:
            ex_add(gid, "game", json.dumps(st, ensure_ascii=False), 0)
        except Exception as e:
            print("[grps] %s" % e)
        return ("wait", None, None)
    return None


def game_handle(chat_id, text, is_group=False, uid=0, name=""):
    t = " ".join((text or "").split())
    if not t or len(t) > 200:
        return None
    if t.lower().startswith("http"):
        return None
    low = _norm_cmd(t)
    row_id, st = game_get(chat_id)
    kind = (st or {}).get("kind")

    if kind == "grps_rps" and any(w in low for w in ("خلص", "النتيجه", "كفايه", "النتيجه النهاييه", "النتيجه النهائيه")):
        game_stop(chat_id, row_id)
        return grps_final(st)

    if kind and any(w in low for w in GAME_END_N):
        game_stop(chat_id, row_id)
        return "قفلنا اللعبة. لو عايز تلعب تاني اكتب \"العب معايا\"."

    closing = (("اقفل" in low or "قفل" in low or "بطل" in low)
               and ("لعبه" in low or "العاب" in low or "الالعاب" in low or "لعب" in low))
    if closing:
        game_stop(chat_id, row_id)
        return "قفلت الألعاب. لو عايز تلعب تاني اكتب: العب معايا."

    xo_words = any(k in low for k in ("اكس او", "اكسو", "xo", "تيك تاك تو", "اكس"))
    xo_two = any(k in low for k in ("ضد", "بيني", "اتنين", "لعبين", "لاعبين", "صحبي", "صاحبي",
                                    "صديقي", "صحابي", "بعض", "هو وصاحبه", "انا وصحبي"))
    if is_group and xo_words and xo_two and "معايا" not in low:
        game_save(chat_id, row_id, {"kind": "grp_xo", "players": {}, "board": [""] * 9, "turn": "X"})
        return ("إكس أو بين اتنين 🤝\nاللي بدأ هو ❌ والتاني ⭕.\n"
                "اكتبوا رقم الخانة بالتبادل (1 لـ 9).")

    for k, words in GAME_STARTS_N.items():
        if any(w in low for w in words):
            if k == "rps" and is_group:
                mr = re.search(r"(\d+)\s*(?:جول|دور)", low)
                rounds = int(mr.group(1)) if mr else 0
                game_save(chat_id, row_id, {"kind": "grps_rps", "players": {}, "round": 1,
                                            "rounds": rounds, "score": {}})
                head = ("لعبة سرية 🤫 ماتش %d جولات.\n" % rounds) if rounds else "لعبة سرية 🤫\n"
                return (head + "كل واحد يبعتلي اختياره في الخاص (حجرة / ورقة / مقص)، "
                        "وأول ما يوصل الاتنين هعلن نتيجة الجولة هنا.\n"
                        "ولو عايزين تخلصوا في أي وقت اكتبوا في الجروب: النتيجة.")
            return game_new(chat_id, row_id, k)

    if any(w in low for w in GAME_MENU_N):
        return GAME_MENU

    if kind and st:
        try:
            return game_move(chat_id, row_id, st, t, uid, name)
        except Exception as e:
            print("[game] %s" % e)
            return None
    return None


OWNER_ID = int(os.environ.get("OWNER_ID") or "5154628639")


def flag_get(kind):
    try:
        rows = ex_rows(kind=kind, limit=1)
        return rows[0][0] if rows else None
    except Exception:
        return None


def allow_list():
    out = []
    try:
        for r in ex_rows(kind="allow", limit=300):
            c = str(r[3] or "").strip()
            if c.isdigit():
                out.append(int(c))
    except Exception as e:
        print("[allow] %s" % e)
    return out


def group_addressed(message, text):
    """هل الكلام موجه للبوت في الجروب؟"""
    for e in (message.get("entities") or []):
        if e.get("type") in ("mention", "text_mention", "bot_command"):
            return True
    rt = message.get("reply_to_message") or {}
    if (rt.get("from") or {}).get("is_bot"):
        return True
    low = (text or "").lower()
    return ("فلاش" in low) or ("flash" in low) or ("يا بوت" in low)


def handle(cfg, message):
    chat_id = message["chat"]["id"]
    chat_type = (message.get("chat") or {}).get("type") or "private"
    is_group = chat_type in ("group", "supergroup")
    frm = message.get("from") or {}
    uid = frm.get("id") or 0
    uname = (frm.get("first_name") or frm.get("username") or "لاعب").strip()
    if chat_id != OWNER_ID and not is_group:
        if flag_get("locked") and chat_id not in allow_list():
            send(cfg, chat_id, "البوت مش متاح دلوقتي.")
            try:
                ex_add(chat_id, "pending", str(chat_id), 0)
                send(cfg, OWNER_ID, "في حد بيحاول يستخدم البوت، رقمه %d.\nلو عايز تسمح له اكتب: اسمح له" % chat_id)
            except Exception as e:
                print("[allow] %s" % e)
            return
    text = (message.get("text") or "").strip()
    photo = message.get("photo") or None
    voice_msg = message.get("voice") or message.get("audio") or message.get("video_note") or None
    caption = (message.get("caption") or "").strip()
    doc = message.get("document") or None
    if is_group and text:
        text = re.sub(r"@\w+", " ", text).strip()

    if is_group and not photo and not group_addressed(message, text):
        if text:
            try:
                g0 = game_handle(chat_id, text, is_group=True, uid=uid, name=uname)
            except Exception as e:
                print("[game] %s" % e)
                g0 = None
            if g0:
                send(cfg, chat_id, g0)
                db_add(chat_id, "user", text)
                db_add(chat_id, "assistant", g0)
        return

    if doc and not text:
        tg(cfg, "sendChatAction", {"chat_id": chat_id, "action": "typing"})
        size = int(doc.get("file_size") or 0)
        if size > 20 * 1024 * 1024:
            send(cfg, chat_id, "الملف كبير أوي، تليجرام نفسه مش بيسمحلي أنزّل أكتر من 20 ميجا.")
            return
        try:
            got = tg_file_bytes(cfg, doc["file_id"])
        except Exception as e:
            print("[doc] %s" % e)
            got = None
        if not got:
            send(cfg, chat_id, "مش عارف أنزّل الملف ده، جرب تبعته تاني.")
            return
        data, _ = got
        kind, payload = extract_document(data, doc.get("file_name"), doc.get("mime_type"))
        if kind == "image":
            photo = [{"file_id": doc["file_id"]}]
        elif kind == "text" and payload and payload.strip():
            head = caption + "\n\n" if caption else ""
            text = (head + "محتوى الملف " + (doc.get("file_name") or "") + ":\n" + payload).strip()
        elif kind == "text":
            send(cfg, chat_id, "الملف ده مفيهوش نص أقدر أقراه.")
            return
        else:
            send(cfg, chat_id, "النوع ده من الملفات مش بقدر أقراه لسه. ابعتلي PDF أو صورة أو ملف نصي.")
            return

    if voice_msg and not text:
        tg(cfg, "sendChatAction", {"chat_id": chat_id, "action": "typing"})
        try:
            got = tg_file_bytes(cfg, voice_msg["file_id"])
        except Exception as e:
            print("[voice] %s" % e)
            got = None
        heard = None
        if got:
            data, fpath = got
            heard = transcribe(cfg, data, fpath.rsplit("/", 1)[-1] or "voice.oga")
        if not heard:
            send(cfg, chat_id, "مش عارف أسمع التسجيل ده دلوقتي. جرب تبعته تاني، أو اكتب اللي عايزه.")
            return
        text = heard
    if not text and not photo:
        send(cfg, chat_id, "مبعتليش كلام ولا صورة. ابعتلي كلام، أو صورة، أو ريكورد وأنا أرد عليك.")
        return
    if text.startswith("/start"):
        send(cfg, chat_id, "أهلاً 👋 أنا FLASH. اكتب اللي انت عايزه، أو ابعتلي صورة.")
        return
    reset_words = ("امسح الذاكرة", "امسح الذاكره", "انسى كل حاجة", "انسى كل حاجه", "ابدأ من الأول", "ابدا من الاول", "/reset", "/forget")
    if any(w in text for w in reset_words):
        db_reset(chat_id)
        send(cfg, chat_id, "مسحت الذاكرة، نبدأ من الأول.")
        return
    if text.startswith("/link") or text.startswith("/url"):
        host = os.environ.get("RENDER_EXTERNAL_HOSTNAME", "")
        send(cfg, chat_id, ("https://%s" % host) if host else "مش عارف اللينك من جوه السيرفر.")
        return
    if text.startswith("/id") or text.startswith("/whoami"):
        send(cfg, chat_id, "رقم الشات: %s" % chat_id)
        return
    if chat_id == OWNER_ID:
        low = " ".join(text.split())
        if any(k in low for k in ("اقفل البوت", "اقفله", "اقفل عليه", "اقفل على الناس")):
            if not flag_get("locked"):
                ex_add(chat_id, "locked", "1", 0)
            send(cfg, chat_id, "قفلته. مفيش حد هيقدر يستخدمه غيرك، ولو حد حاول هبلغك.")
            return
        if any(k in low for k in ("افتح البوت", "افتحه للكل", "افتحه للناس", "افتحه")):
            for r in ex_rows(kind="locked", limit=50):
                ex_done(r[0])
            send(cfg, chat_id, "فتحته، أي حد يقدر يستخدمه دلوقتي.")
            return
        if "اسمح" in low:
            n = _digits(low)
            if not n:
                pend = ex_rows(kind="pending", limit=50)
                if pend:
                    n = int(pend[-1][3])
                    ex_done(pend[-1][0])
            if n:
                if n not in allow_list():
                    ex_add(chat_id, "allow", str(n), 0)
                send(cfg, chat_id, "سمحتله، يقدر يستخدمه دلوقتي.")
            else:
                send(cfg, chat_id, "مفيش حد مستني إذن دلوقتي.")
            return
        if "امنع" in low or "شيله" in low:
            n = _digits(low)
            if not n:
                pend = ex_rows(kind="pending", limit=50)
                if pend:
                    n = int(pend[-1][3])
                    ex_done(pend[-1][0])
            if n:
                for r in ex_rows(kind="allow", limit=300):
                    if str(r[3] or "").strip() == str(n):
                        ex_done(r[0])
                send(cfg, chat_id, "منعته، مش هيقدر يستخدمه تاني.")
            else:
                send(cfg, chat_id, "قولي رقمه اللي في القايمة وأنا أمنعه.")
            return
        if "مين مسموح" in low or "القايمة" in low:
            a = allow_list()
            send(cfg, chat_id, ("المسموح لهم: " + "، ".join(str(x) for x in a)) if a else "مفيش حد مخصوص، البوت مفتوح للكل.")
            return

    if text and not photo and not is_group:
        low0 = " ".join(text.split()).lower()
        choice0 = None
        if any(w in low0 for w in ("حجرة", "حجر", "ورقة", "ورقه", "مقص")):
            if any(w in low0 for w in ("حجرة", "حجر", "rock")):
                choice0 = "حجرة"
            elif any(w in low0 for w in ("ورقة", "ورقه", "paper")):
                choice0 = "ورقة"
            elif any(w in low0 for w in ("مقص", "scissors")):
                choice0 = "مقص"
        if choice0:
            try:
                got = grps_submit(uid, uname, choice0)
            except Exception as e:
                print("[grps] %s" % e)
                got = None
            if got:
                if got[0] == "wait":
                    send(cfg, chat_id, "وصلني اختيارك 🤫 مستني التاني.")
                    db_add(chat_id, "user", text)
                    return
                gid, text_res = got[1], got[2]
                send(cfg, gid, text_res)
                send(cfg, chat_id, "وصلني اختيارك، والنتيجة نزلت في الجروب.")
                db_add(chat_id, "user", text)
                return

    if text and not photo:
        try:
            g = game_handle(chat_id, text, is_group=is_group, uid=uid, name=uname)
        except Exception as e:
            print("[game] %s" % e)
            g = None
        if g:
            send(cfg, chat_id, g)
            db_add(chat_id, "user", text)
            db_add(chat_id, "assistant", g)
            return

    tg(cfg, "sendChatAction", {"chat_id": chat_id, "action": "typing"})

    if text and not photo and any(k in text for k in PHOTO_WORDS):
        q = text
        for w in PHOTO_WORDS + ("هات", "جيب", "اعمل", "عايز", "لي", "ليا", "من", "على"):
            q = q.replace(w, " ")
        q = " ".join(q.split())
        subj = q or text
        nxt = any(w in text for w in NEXT_WORDS)
        if send_photo_for(cfg, chat_id, subj, next_one=nxt):
            db_add(chat_id, "user", text)
            return

    if text and not photo and wants_image(text):
        try:
            pr = image_prompt(cfg, text)
            print("[img] %s" % pr)
            data = gen_image(cfg, pr)
            if tg_send_photo(cfg, chat_id, data, caption="اتفضل"):
                db_add(chat_id, "user", text)
                return
            send(cfg, chat_id, "مش عارف أطلع الصورة دلوقتي، جرب تاني بعد شوية.")
            return
        except Exception as e:
            print("[img] %s" % e)
            send(cfg, chat_id, "مش عارف أطلع الصورة دلوقتي، جرب تاني بعد شوية.")
            return

    extra = ""
    try:
        extra = live_context(cfg, text, chat_id) if text else time_line()
    except Exception as e:
        print("[live] %s" % e)
    if text:
        links = URL_RE.findall(text)[:2]
        for u in links:
            try:
                body = read_link(u)
                if body:
                    extra += "\n\nمحتوى اللينك %s:\n%s" % (u, body)
            except Exception as e:
                print("[link] %s" % e)

    try:
        learned = ex_rows(chat_id=chat_id, kind="learn", limit=8)
        if learned:
            blob = "\n---\n".join(r[3] for r in learned)
            extra += "\n\nمواد اتعلمتها وحفظتها:\n" + blob[:5000]
    except Exception as e:
        print("[learn] %s" % e)
    try:
        facts = ex_rows(chat_id=chat_id, kind="fact", limit=25)
        if facts:
            extra += "\n\nمعلومات عن المستخدم حفظتها قبل كده:\n" + "\n".join("- " + r[3] for r in facts)
    except Exception as e:
        print("[facts] %s" % e)
    last = LAST_IMG.get(str(chat_id))
    if last:
        extra += "\n\nآخر صورة رسمتها كانت بوصف: " + last[:400]
    if chat_id:
        try:
            seen_f = []
            for r in ex_rows(chat_id=chat_id, kind="fact", limit=30):
                c = " ".join((r[3] or "").split())[:200]
                if c and c not in seen_f:
                    seen_f.append(c)
            if seen_f:
                extra += ("\n\nحاجات انت عارفها عن المستخدم من الكلام اللي قبلك "
                          "(استعملها بشكل طبيعي من غير ما تقول إنك بتقراها):\n"
                          + "\n".join("- " + c for c in seen_f[:20]))
        except Exception as e:
            print("[facts] %s" % e)
    sys_prompt = (cfg["SYSTEM_PROMPT"] + "\n\n" + PERSONA_HINT + "\n" + EMPATHY_HINT + "\n" + FUN_HINT + "\n" + TONE_HINT + "\n" + VOICE_HINT + "\n" + LANG_HINT + "\n" + CAPS_HINT
                  + "\n\nمعلومات حية استخدمها في ردك لو المستخدم سأل عن حاجة ليها علاقة:\n" + extra
                  + "\n\nقاعدة مهمة: لو فيه نتايج بحث في النت فوق، اعتمد عليها قبل الخرايط وقبل أي حاجة انت فاكرها. "
                  + "ومتألفش أسماء أماكن أو عناوين أو أرقام أو تفاصيل. لو المعلومة مش موجودة فوق، قول إنك مش متأكد أو مش لاقيها.")

    if photo:
        try:
            b64 = tg_photo_b64(cfg, photo[-1]["file_id"])
        except Exception as e:
            print("[photo] %s" % e)
            b64 = None
        if not b64:
            send(cfg, chat_id, "مش عارف أفتح الصورة دي، جرب تبعتها تاني.")
            return
        history = db_history(chat_id)
        db_add(chat_id, "user", ("[صورة] " + caption).strip())
        content = [
            {"type": "text", "text": caption or "إيه اللي في الصورة؟ وصفها باختصار."},
            {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + b64}},
        ]
        messages = [{"role": "system", "content": sys_prompt}] + history + [{"role": "user", "content": content}]
        reply = ask_vision(cfg, messages)
        user_text = caption
    else:
        db_add(chat_id, "user", text)
        messages = [{"role": "system", "content": sys_prompt}] + db_history(chat_id)
        reply = ask(cfg, messages)
        prev = ""
        try:
            for m in reversed(db_history(chat_id)):
                if m.get("role") == "assistant":
                    prev = m.get("content") or ""
                    break
        except Exception:
            pass
        if is_degenerate(reply, prev):
            try:
                reply = ask(cfg, messages, skip=1)
            except Exception as e:
                print("[retry] %s" % e)
        user_text = text

    mreact = re.match(r"\s*\[REACT\]\s*(\S+)", reply)
    if mreact:
        try:
            tg_react(cfg, chat_id, message.get("message_id"), mreact.group(1))
        except Exception as e:
            print("[react] %s" % e)
        reply = reply[mreact.end():].strip()

    mrem = re.search(r"\[REMIND\]\s*(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})[^|]*\|\s*(.+)", reply, re.S)
    if mrem:
        when_s = "%s %s" % (mrem.group(1), mrem.group(2))
        txt = mrem.group(3).strip()[:300]
        try:
            due = int(time.mktime(time.strptime(when_s, "%Y-%m-%d %H:%M")))
            due -= int(now_local().utcoffset().total_seconds())
            if due > time.time() - 120:
                ex_add(chat_id, "reminder", txt, due)
                send(cfg, chat_id, "تمام، هفكرك الساعة %s." % ar_time(due))
                db_add(chat_id, "user", user_text)
                db_add(chat_id, "assistant", "ظبطت تذكير")
                return
        except Exception as e:
            print("[remind-parse] %s" % e)

    mlearn = re.search(r"\[LEARN\]\s*(.+)", reply, re.S)
    if mlearn:
        txt = " ".join(mlearn.group(1).split())[:1500]
        if txt:
            ex_add(chat_id, "learn", txt, 0)
            db_add(chat_id, "user", user_text)
            db_add(chat_id, "assistant", "اتعلمت المادة دي")
            send(cfg, chat_id, "اتعلمتها. اسألني فيها في أي وقت.")
            return

    for fm in re.findall(r"\[FACT\]\s*([^\n\[]+)", reply):
        txt = " ".join(fm.split())[:300]
        bad = ("؟" in txt or "?" in txt or len(txt) < 4 or
               txt.startswith(("ازاي", "إزاي", "ايه", "إيه", "ليه", "مين", "فين")))
        if not bad:
            try:
                ex_add(chat_id, "fact", txt, 0)
                print("[fact] %s" % txt)
            except Exception as e:
                print("[fact] %s" % e)
    reply = re.sub(r"\[FACT\][^\n\[]*", "", reply).strip()

    mnote = re.search(r"\[NOTE\]\s*(.+)", reply, re.S)
    if mnote:
        txt = " ".join(mnote.group(1).split())[:500]
        if txt:
            ex_add(chat_id, "note", txt, 0)
            send(cfg, chat_id, "حفظت.")
            db_add(chat_id, "user", user_text)
            db_add(chat_id, "assistant", "حفظت الحاجة")
            return

    mphoto = re.search(r"\[PHOTO\]\s*(.+)", reply, re.S)
    if mphoto:
        q = " ".join(mphoto.group(1).split())[:100]
        nxt = any(w in user_text for w in NEXT_WORDS)
        if send_photo_for(cfg, chat_id, q, next_one=nxt):
            db_add(chat_id, "user", user_text)
            return
        send(cfg, chat_id, "جربت كذا صورة ومقدرتش أبعتهم. جرب تطلب حاجة تانية أو خليني أرسمها.")
        db_add(chat_id, "user", user_text)
        db_add(chat_id, "assistant", "مفيش صورة حقيقية")
        return

    for marker in ("[DRAW]", "[صورة]"):
        if marker in reply:
            pr = reply.split(marker, 1)[1].strip()
            pr = " ".join(pr.split())[:400]
            if pr:
                try:
                    img = gen_image(cfg, pr)
                    if deliver_photo(cfg, chat_id, img, "اتفضل"):
                        LAST_IMG[str(chat_id)] = pr
                        db_add(chat_id, "user", user_text)
                        return
                except Exception as e:
                    print("[img2] %s" % e)
                send(cfg, chat_id, "مش عارف أطلع الصورة دلوقتي، جرب تاني بعد شوية.")
                return
            break

    if not reply.strip():
        db_add(chat_id, "assistant", "(رديت بإيموجي)")
        return

    reply = format_telegram(reply)
    voice_marked = "[VOICE]" in reply
    if voice_marked:
        reply = reply.replace("[VOICE]", "").strip()
    db_add(chat_id, "assistant", reply)
    mode = (cfg.get("VOICE_MODE") or "text").lower()
    if mode == "voice":
        send_voice(cfg, chat_id, reply)
    elif mode == "both":
        send(cfg, chat_id, reply)
        send_voice(cfg, chat_id, reply)
    elif voice_marked or wants_voice(user_text):
        send_voice(cfg, chat_id, reply)
    else:
        send(cfg, chat_id, reply)


def process(cfg, update):
    msg = update.get("message") or update.get("edited_message")
    if msg:
        try:
            handle(cfg, msg)
        except Exception as e:
            print("[error] %s" % e)


class Handler(BaseHTTPRequestHandler):
    cfg = None

    def _ok(self, body=b"ok"):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._ok(b"FLASH is alive")

    def do_POST(self):
        path = self.path.strip("/")
        if path != self.cfg["WEBHOOK_PATH"]:
            self.send_response(404)
            self.end_headers()
            return
        length = int(self.headers.get("content-length", 0))
        raw = self.rfile.read(length) if length else b"{}"
        self._ok()
        try:
            update = json.loads(raw.decode("utf-8"))
        except Exception:
            return
        threading.Thread(target=process, args=(self.cfg, update), daemon=True).start()

    def log_message(self, *args):
        pass


def main():
    cfg = load_config()
    if not cfg.get("BOT_TOKEN") or not cfg.get("API_KEY"):
        print("ناقص BOT_TOKEN أو API_KEY")
        return 1
    try:
        db_init(cfg.get("DATABASE_URL"))
    except Exception as e:
        print("[db] فشل الاتصال بقاعدة البيانات: %s" % e)
        return 1
    Handler.cfg = cfg
    threading.Thread(target=reminder_loop, args=(cfg,), daemon=True).start()

    host = os.environ.get("RENDER_EXTERNAL_HOSTNAME", "")
    if host:
        hook = "https://%s/%s" % (host, cfg["WEBHOOK_PATH"])
        r = tg(cfg, "setWebhook", {"url": hook, "drop_pending_updates": True})
        print("webhook -> %s : %s" % (hook, r))

    port = int(cfg.get("PORT") or os.environ.get("PORT") or 8080)
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print("FLASH web شغال على بورت %s" % port)
    srv.serve_forever()


if __name__ == "__main__":
    main()
