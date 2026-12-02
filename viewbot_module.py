"""
Telegram Görüntülenme Botu Modülü (Tamamen İzole)
- Mevcut forwarder hesaplarını (Hoca hesapları hariç) çakışmasız paylaşır.
- 50TR ve QR/StringSession hesaplarını kendi izole client havuzunda yönetir.
- Forwarder kurallarına, mesaj yönlendirmeye ve oturumlara ASLA müdahale etmez.
"""

import asyncio
import base64
import datetime
import io
import json
import os
import random
import re
import uuid
from collections import deque
from pathlib import Path
from typing import Optional

import qrcode
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.orm import Session
from telethon import TelegramClient
from telethon.errors import FloodWaitError, UserAlreadyParticipantError
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import GetMessagesViewsRequest, ImportChatInviteRequest

from database import Account, SessionLocal, User, ViewBotAccount, ViewBotChat, ViewBotSetting

router = APIRouter()
templates = Jinja2Templates(directory="templates")

# Forwarder'daki app.py'den inject edilecek referanslar
_forwarder_clients: dict = {}
_api_id: int = int(os.getenv("API_ID", "37347062"))
_api_hash: str = os.getenv("API_HASH", "9bc48bc153c6c5351cc2aa7335851695")

# İzole Görüntülenme Botu Client Havuzu (sadece forwarder_account_id is None olanlar için)
viewbot_clients: dict[int, TelegramClient] = {}
viewbot_watchers: dict[str, asyncio.Task] = {}
viewbot_qr_jobs: dict[str, dict] = {}
viewbot_logs: deque = deque(maxlen=150)

viewbot_stats = {
    "messages_processed": 0,
    "views_incremented": 0,
    "last_activity": None,
}

_connect_semaphore = asyncio.Semaphore(4)
_engine_started = False

EXCLUDED_HOCA_NAMES = {
    "levent hoca",
    "kayhan hoca",
    "türkan hoca",
    "turkan hoca",
    "tamer hoca",
    "murat hoca",
    "erdoğan hoca",
    "erdogan hoca",
    "derya hoca",
    "cüneyt hoca",
    "cuneyt hoca",
    "ufuk hoca",
    "alper hoca",
}


def is_excluded_hoca(name: Optional[str]) -> bool:
    """Adında 'hoca' geçen veya hariç tutulan hoca isimlerinden biri olan hesapları engeller."""
    if not name:
        return False
    low = name.strip().lower()
    if "hoca" in low:
        return True
    return low in EXCLUDED_HOCA_NAMES


def vb_log(msg: str) -> None:
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    viewbot_logs.append(line)
    print(f"[ViewBot] {line}")


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def check_viewbot_auth(request: Request) -> bool:
    return bool(request.session.get("is_viewbot") or request.session.get("is_hukumdar"))


def get_setting(db: Session, key: str, default: str) -> str:
    row = db.query(ViewBotSetting).filter(ViewBotSetting.key == key).first()
    return row.value if row and row.value is not None else default


def set_setting(db: Session, key: str, value: str) -> None:
    row = db.query(ViewBotSetting).filter(ViewBotSetting.key == key).first()
    if row:
        row.value = str(value)
    else:
        db.add(ViewBotSetting(key=key, value=str(value)))
    db.commit()


def sync_50tr_to_kayhan(db: Session) -> int:
    """50TR hesaplarını Forwarder içindeki Kayhan kullanıcısına ekler ve ViewBot ile tek bağlantıda paylaşır."""
    json_path = Path("viewbot_sessions_50.json")
    if not json_path.exists():
        return 0
    kayhan = db.query(User).filter(User.username == "kayhan").first()
    if not kayhan:
        return 0

    added = 0
    try:
        entries = json.loads(json_path.read_text(encoding="utf-8"))
        for item in entries:
            phone = str(item.get("phone", "")).strip()
            sess = str(item.get("session", "")).strip()
            if not phone or not sess:
                continue

            vb = db.query(ViewBotAccount).filter(ViewBotAccount.phone == phone).first()
            vb_name = (vb.name if vb and vb.name and vb.name != phone else phone)

            acc = db.query(Account).filter(Account.phone == phone).first()
            if not acc:
                acc = Account(
                    user_id=kayhan.id,
                    name=vb_name,
                    phone=phone,
                    api_id=str(_api_id),
                    api_hash=_api_hash,
                    session_file=f"str:{sess}",
                    is_active=True,
                )
                db.add(acc)
                db.flush()
                added += 1
            elif acc.user_id is None:
                acc.user_id = kayhan.id

            if vb:
                if vb.forwarder_account_id is None:
                    vb.forwarder_account_id = acc.id
                if vb.id in viewbot_clients:
                    viewbot_clients.pop(vb.id, None)
        db.commit()
    except Exception as exc:
        vb_log(f"50TR Kayhan aktarım hatası: {exc}")
        db.rollback()
    return added


def sync_viewbot_accounts(db: Session) -> dict:
    """
    1) Mevcut forwarder Account tablosundaki hesapları (Hoca'lar hariç) ViewBotAccount'a senkronize eder.
    2) viewbot_sessions_50.json dosyasındaki 50TR hesaplarını ekler (henüz yoksa).
    3) Yanlışlıkla Hoca adıyla eklenmiş kayıt varsa pasifize eder/siler.
    """
    added_fwd = 0
    added_50 = 0
    removed_hoca = 0

    # Hoca kontrolü: mevcut ViewBotAccount içinde adı 'hoca' olan varsa temizle
    for vb in db.query(ViewBotAccount).all():
        if is_excluded_hoca(vb.name):
            if vb.id in viewbot_clients:
                viewbot_clients.pop(vb.id, None)
            db.delete(vb)
            removed_hoca += 1

    # 1. Forwarder hesaplarını çek (Hoca'lar hariç!)
    fwd_accounts = db.query(Account).all()
    for acc in fwd_accounts:
        if is_excluded_hoca(acc.name):
            # Eğer forwarder_account_id ile daha önce eklenmişse onu da kaldır
            existing_hoca = db.query(ViewBotAccount).filter(
                ViewBotAccount.forwarder_account_id == acc.id
            ).first()
            if existing_hoca:
                db.delete(existing_hoca)
                removed_hoca += 1
            continue

        phone_key = (acc.phone or f"fwd_{acc.id}").strip()
        existing = db.query(ViewBotAccount).filter(
            (ViewBotAccount.forwarder_account_id == acc.id) | (ViewBotAccount.phone == phone_key)
        ).first()

        if not existing:
            db.add(
                ViewBotAccount(
                    forwarder_account_id=acc.id,
                    phone=phone_key,
                    name=acc.name or phone_key,
                    source_type="forwarder",
                    is_enabled=True,
                )
            )
            added_fwd += 1
        else:
            # Mevcutsa forwarder bağını her zaman koru; özel isim konulmamışsa forwarder adını al
            if existing.forwarder_account_id is None:
                existing.forwarder_account_id = acc.id
            if (not existing.name or existing.name == existing.phone) and acc.name:
                existing.name = acc.name

    # 2. 50TR hesaplarını yükle
    json_path = Path("viewbot_sessions_50.json")
    if json_path.exists():
        try:
            entries = json.loads(json_path.read_text(encoding="utf-8"))
            for item in entries:
                phone = str(item.get("phone", "")).strip()
                sess = str(item.get("session", "")).strip()
                uid = str(item.get("user_id", "")).strip()
                if not phone or not sess:
                    continue
                existing = db.query(ViewBotAccount).filter(ViewBotAccount.phone == phone).first()
                if not existing:
                    db.add(
                        ViewBotAccount(
                            forwarder_account_id=None,
                            phone=phone,
                            name=phone,  # Bağlanınca Telegram'dan gerçek ismi çekilecek
                            session_string=sess,
                            user_id_tg=uid,
                            source_type="50tr",
                            is_enabled=True,
                        )
                    )
                    added_50 += 1
        except Exception as exc:
            vb_log(f"50TR JSON okuma hatası: {exc}")

    # Varsayılan ayarları oluştur
    defaults = {
        "view_limit": "50",
        "min_delay": "0.5",
        "max_delay": "2.5",
        "is_running": "1",
    }
    for k, v in defaults.items():
        if not db.query(ViewBotSetting).filter(ViewBotSetting.key == k).first():
            db.add(ViewBotSetting(key=k, value=v))

    db.commit()
    return {"added_fwd": added_fwd, "added_50": added_50, "removed_hoca": removed_hoca}


def get_client_for_vb_account(v_acc: ViewBotAccount) -> Optional[TelegramClient]:
    """Hesap forwarder'dan geliyorsa mevcut forwarder client'ını döndürür (sıfır çakışma!)."""
    if v_acc.forwarder_account_id:
        return _forwarder_clients.get(v_acc.forwarder_account_id)
    return viewbot_clients.get(v_acc.id)


async def connect_single_viewbot_account(v_acc_id: int) -> bool:
    """Sadece forwarder dışındaki (50TR/QR/Manual) hesapları izole havuza bağlar."""
    async with _connect_semaphore:
        with SessionLocal() as db:
            v_acc = db.query(ViewBotAccount).filter(ViewBotAccount.id == v_acc_id).first()
            if not v_acc or v_acc.forwarder_account_id or not v_acc.session_string or not v_acc.is_enabled:
                return False
            if is_excluded_hoca(v_acc.name):
                return False

            existing = viewbot_clients.get(v_acc.id)
            if existing and existing.is_connected():
                return True

            client = TelegramClient(StringSession(v_acc.session_string), _api_id, _api_hash)
            try:
                await asyncio.wait_for(client.connect(), timeout=15)
                if await client.is_user_authorized():
                    me = await client.get_me()
                    viewbot_clients[v_acc.id] = client
                    # İsmi olanlar ismiyle gelsin: henüz özel isim konmadıysa Telegram adını yaz
                    tg_name = " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip()
                    if tg_name and not is_excluded_hoca(tg_name):
                        if not v_acc.name or v_acc.name == v_acc.phone or v_acc.name.startswith("+"):
                            v_acc.name = tg_name
                    if not v_acc.user_id_tg and me:
                        v_acc.user_id_tg = str(me.id)
                    db.commit()
                    return True
                else:
                    await client.disconnect()
            except Exception as exc:
                vb_log(f"[{v_acc.phone}] Bağlantı hatası: {exc}")
                try:
                    await client.disconnect()
                except Exception:
                    pass
            return False


async def get_active_vb_clients() -> list[tuple[ViewBotAccount, TelegramClient]]:
    """Kullanıma açık (is_enabled=True) ve şu an bağlı tüm client'ları döndürür."""
    active: list[tuple[ViewBotAccount, TelegramClient]] = []
    with SessionLocal() as db:
        rows = db.query(ViewBotAccount).filter(ViewBotAccount.is_enabled == True).all()
        for r in rows:
            if is_excluded_hoca(r.name):
                continue
            c = get_client_for_vb_account(r)
            if c and c.is_connected():
                active.append((r, c))
    return active


async def boost_view_single(
    client: TelegramClient,
    label: str,
    chat_id: int | str,
    msg_id: int,
    min_d: float,
    max_d: float,
    raw_input: Optional[str] = None,
) -> bool:
    await asyncio.sleep(random.uniform(max(0.1, min_d), max(0.2, max_d)))
    try:
        if not client.is_connected():
            try:
                await asyncio.wait_for(client.connect(), timeout=10)
            except Exception:
                return False

        peer_key = int(chat_id) if str(chat_id).lstrip("-").isdigit() else chat_id
        try:
            ent = await client.get_input_entity(peer_key)
        except Exception:
            # Hesap henüz bu kanalı cache'lemediyse raw_input (örn: https://t.me/ketumhane) üzerinden bul + katıl
            if raw_input:
                uname = raw_input.split("t.me/")[-1].strip("/").split("?")[0] if "t.me/" in raw_input else raw_input.lstrip("@")
                if uname and not uname.startswith("+"):
                    ent_full = await client.get_entity(uname)
                    try:
                        await client(JoinChannelRequest(ent_full))
                    except UserAlreadyParticipantError:
                        pass
                    except Exception:
                        pass
                    ent = await client.get_input_entity(ent_full)
                else:
                    raise
            else:
                raise

        await client(GetMessagesViewsRequest(peer=ent, id=[msg_id], increment=True))
        try:
            await client.send_read_acknowledge(ent, max_id=msg_id)
        except Exception:
            pass
        viewbot_stats["views_incremented"] += 1
        viewbot_stats["last_activity"] = datetime.datetime.now().strftime("%H:%M:%S")
        return True
    except FloodWaitError as fw:
        vb_log(f"[{label}] FloodWait {fw.seconds}sn (atlandı)")
        return False
    except Exception:
        return False


async def boost_message_across_accounts(chat_id: int | str, msg_id: int, raw_input: Optional[str] = None) -> None:
    with SessionLocal() as db:
        if get_setting(db, "is_running", "1") != "1":
            return
        limit = max(1, int(get_setting(db, "view_limit", "50")))
        min_d = float(get_setting(db, "min_delay", "0.5"))
        max_d = float(get_setting(db, "max_delay", "2.5"))

    active = await get_active_vb_clients()
    if not active:
        vb_log(f"⚠️ Mesaj #{msg_id} için bağlı aktif hesap yok!")
        return

    random.shuffle(active)
    selected = active[:limit]
    viewbot_stats["messages_processed"] += 1
    vb_log(f"👁️ Hedef {chat_id} | Mesaj #{msg_id} için {len(selected)} hesap ile görüntülenme atılıyor...")

    tasks = [
        boost_view_single(c, acc.name or acc.phone, chat_id, msg_id, min_d, max_d, raw_input=raw_input)
        for acc, c in selected
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    ok_cnt = sum(1 for r in results if r is True)
    vb_log(f"✅ Mesaj #{msg_id} tamamlandı: {ok_cnt}/{len(selected)} hesap görüntülenme attı.")


async def _pick_watcher_client(chat_key, raw_input: Optional[str] = None):
    """Aktif bağlı hesaplardan gruba erişebilen sağlam bir gözlemci (watcher) seçer."""
    active = await get_active_vb_clients()
    for acc, c in active:
        try:
            if not c.is_connected():
                continue
            try:
                ent = await c.get_entity(chat_key)
                return acc, c, ent
            except Exception:
                if raw_input and "t.me/" in raw_input and "+" not in raw_input:
                    uname = raw_input.split("t.me/")[-1].strip("/").split("?")[0]
                    ent = await c.get_entity(uname)
                    return acc, c, ent
        except Exception:
            continue
    return None, None, None


async def poll_viewbot_chat(chat_id_db: int, target: str) -> None:
    chat_key = int(target) if str(target).lstrip("-").isdigit() else target
    watcher_client = None
    entity = None
    watcher_name = "?"
    raw_input = None

    with SessionLocal() as db:
        r0 = db.query(ViewBotChat).filter(ViewBotChat.id == chat_id_db).first()
        raw_input = r0.raw_input if r0 else None

    for _ in range(5):
        acc, c, ent = await _pick_watcher_client(chat_key, raw_input=raw_input)
        if c and ent:
            watcher_client = c
            entity = ent
            watcher_name = acc.name or acc.phone
            title = getattr(entity, "title", None)
            if title:
                with SessionLocal() as db:
                    row = db.query(ViewBotChat).filter(ViewBotChat.id == chat_id_db).first()
                    if row and (not row.title or row.title == row.target):
                        row.title = title
                        db.commit()
            vb_log(f"📡 İzleme başladı: {title or target} (Gözlemci: {watcher_name})")
            break
        await asyncio.sleep(5)

    if not watcher_client or not entity:
        vb_log(f"⚠️ {target} grubuna erişebilen aktif hesap bulunamadı.")
        return

    seen_ids: set[int] = set()
    last_seen_id: int = 0
    try:
        init_msgs = await watcher_client.get_messages(entity, limit=10)
        for m in init_msgs:
            seen_ids.add(m.id)
            if m.id > last_seen_id:
                last_seen_id = m.id
    except Exception:
        pass

    err_streak = 0
    while True:
        await asyncio.sleep(5)
        try:
            with SessionLocal() as db:
                row = db.query(ViewBotChat).filter(ViewBotChat.id == chat_id_db).first()
                if not row:
                    break
                raw_input = row.raw_input
                if not row.is_active or get_setting(db, "is_running", "1") != "1":
                    continue

            # Gözlemci düştüyse veya ardışık hata verdiyse hemen başka bir aktif hesaba geç (Failover!)
            if not watcher_client or not watcher_client.is_connected() or err_streak >= 2:
                acc_new, c_new, ent_new = await _pick_watcher_client(chat_key, raw_input=raw_input)
                if c_new and ent_new:
                    watcher_client = c_new
                    entity = ent_new
                    watcher_name = acc_new.name or acc_new.phone
                    err_streak = 0
                    vb_log(f"🔄 Gözlemci değişti ({target}): Yeni gözlemci {watcher_name}")
                else:
                    await asyncio.sleep(5)
                    continue

            msgs = await watcher_client.get_messages(entity, limit=20)
            err_streak = 0
            for m in reversed(msgs):
                if m.id > last_seen_id and m.id not in seen_ids:
                    seen_ids.add(m.id)
                    if m.id > last_seen_id:
                        last_seen_id = m.id
                    asyncio.create_task(boost_message_across_accounts(chat_key, m.id, raw_input=raw_input))
        except asyncio.CancelledError:
            break
        except Exception as exc:
            err_streak += 1
            vb_log(f"⚠️ Poll hatası ({target} / {watcher_name}): {exc}")
            await asyncio.sleep(3)


def start_watcher_for_chat(chat_row: ViewBotChat) -> None:
    t = str(chat_row.target)
    if t in viewbot_watchers and not viewbot_watchers[t].done():
        return
    viewbot_watchers[t] = asyncio.create_task(poll_viewbot_chat(chat_row.id, t))


async def join_target_with_active_accounts(raw_target: str) -> tuple[int, Optional[str], Optional[str]]:
    invite_match = re.search(r"(?:t\.me/\+|joinchat/)([A-Za-z0-9_-]+)", raw_target)
    active = await get_active_vb_clients()
    joined = 0
    resolved_id = None
    title = None

    for acc, c in active:
        try:
            if invite_match:
                res = await c(ImportChatInviteRequest(invite_match.group(1)))
                if hasattr(res, "chats") and res.chats:
                    ch = res.chats[0]
                    cid = str(getattr(ch, "id", ""))
                    if cid and not cid.startswith("-"):
                        cid = f"-100{cid}" if getattr(ch, "megagroup", False) or getattr(ch, "broadcast", False) else f"-{cid}"
                    resolved_id = cid
                    title = getattr(ch, "title", None)
                joined += 1
            elif raw_target.startswith("@") or "t.me/" in raw_target:
                uname = raw_target.split("t.me/")[-1].strip("/").split("?")[0]
                ent = await c.get_entity(uname)
                await c(JoinChannelRequest(ent))
                cid = str(ent.id)
                if cid and not cid.startswith("-"):
                    cid = f"-100{cid}" if getattr(ent, "megagroup", False) or getattr(ent, "broadcast", False) else f"-{cid}"
                resolved_id = cid
                title = getattr(ent, "title", uname)
                joined += 1
            else:
                # Doğrudan -100... ID girilmişse
                peer_key = int(raw_target) if raw_target.lstrip("-").isdigit() else raw_target
                ent = await c.get_entity(peer_key)
                resolved_id = raw_target
                title = getattr(ent, "title", raw_target)
                joined += 1
            await asyncio.sleep(random.uniform(0.5, 1.2))
        except UserAlreadyParticipantError:
            joined += 1
        except FloodWaitError as fw:
            vb_log(f"[{acc.name or acc.phone}] Katılım FloodWait {fw.seconds}sn")
        except Exception:
            pass

    return joined, resolved_id, title


async def start_viewbot_engine(forwarder_clients_ref: dict, api_id: int, api_hash: str) -> None:
    """app.py lifespan'dan çağrılır. Arka planda 50TR hesaplarını bağlar ve watcher'ları başlatır."""
    global _forwarder_clients, _api_id, _api_hash, _engine_started
    _forwarder_clients = forwarder_clients_ref
    _api_id = api_id
    _api_hash = api_hash

    if _engine_started:
        return
    _engine_started = True

    with SessionLocal() as db:
        res = sync_viewbot_accounts(db)
        vb_log(f"Senkronizasyon: +{res['added_fwd']} Forwarder, +{res['added_50']} 50TR, -{res['removed_hoca']} Hoca filtrelendi.")

        # İzole hesapları arka planda bağla (Forwarder açılışını asla bloklamaz)
        isolated_ids = [
            r.id for r in db.query(ViewBotAccount).filter(
                ViewBotAccount.forwarder_account_id == None,
                ViewBotAccount.is_enabled == True,
            ).all()
        ]
        chats = db.query(ViewBotChat).filter(ViewBotChat.is_active == True).all()

    async def _bg_boot():
        await asyncio.sleep(4)  # Forwarder kendi client'larını rahatça başlatsın
        if isolated_ids:
            vb_log(f"🔌 {len(isolated_ids)} adet izole (50TR/Ek) hesap arka planda bağlanıyor...")
            await asyncio.gather(*(connect_single_viewbot_account(vid) for vid in isolated_ids), return_exceptions=True)
            vb_log(f"✅ İzole bağlantılar tamamlandı. Bağlı izole hesap: {len(viewbot_clients)}")

        with SessionLocal() as db2:
            active_chats = db2.query(ViewBotChat).filter(ViewBotChat.is_active == True).all()
            for ch in active_chats:
                start_watcher_for_chat(ch)

        # Watchdog: kopan bağlantıları ve duran watcher'ları her 60sn'de bir toparlar
        while True:
            await asyncio.sleep(60)
            try:
                reconnected = 0
                for acc_id, fc in list(_forwarder_clients.items()):
                    if fc and not fc.is_connected():
                        try:
                            await asyncio.wait_for(fc.connect(), timeout=12)
                            if fc.is_connected():
                                reconnected += 1
                        except Exception:
                            pass
                for vid, vc in list(viewbot_clients.items()):
                    if vc and not vc.is_connected():
                        try:
                            await asyncio.wait_for(vc.connect(), timeout=12)
                            if vc.is_connected():
                                reconnected += 1
                        except Exception:
                            pass
                if reconnected:
                    vb_log(f"♻️ Watchdog: {reconnected} kopan hesap yeniden bağlandı.")

                with SessionLocal() as db3:
                    for ch in db3.query(ViewBotChat).filter(ViewBotChat.is_active == True).all():
                        t = str(ch.target)
                        if t not in viewbot_watchers or viewbot_watchers[t].done():
                            start_watcher_for_chat(ch)
            except Exception:
                pass

    asyncio.create_task(_bg_boot())


# ── ROUTE'LAR ──

@router.post("/viewbot/login")
async def viewbot_login(request: Request, password: str = Form(...), db: Session = Depends(get_db)):
    clean_pw = password.strip()
    custom_pw = get_setting(db, "panel_password", "")
    valid_list = ["goruntu123", "hükümdar123", "hukumdar123"]
    if custom_pw:
        valid_list.append(custom_pw)

    if clean_pw in valid_list:
        request.session["is_viewbot"] = True
        return RedirectResponse(url="/viewbot", status_code=303)

    request.session["login_error"] = "Görüntülenme Botu şifresi hatalı."
    return RedirectResponse(url="/login", status_code=303)


@router.get("/viewbot/logout")
async def viewbot_logout(request: Request):
    request.session.pop("is_viewbot", None)
    return RedirectResponse(url="/login", status_code=303)


@router.get("/viewbot", response_class=HTMLResponse)
async def viewbot_page(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return RedirectResponse(url="/login", status_code=303)
    sync_viewbot_accounts(db)
    return templates.TemplateResponse(request=request, name="viewbot.html", context={})


@router.get("/viewbot/api/status")
async def viewbot_status(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)

    sync_viewbot_accounts(db)
    accounts = db.query(ViewBotAccount).order_by(ViewBotAccount.source_type.asc(), ViewBotAccount.id.asc()).all()
    chats = db.query(ViewBotChat).order_by(ViewBotChat.id.desc()).all()

    acc_list = []
    connected_count = 0
    enabled_count = 0
    for a in accounts:
        if is_excluded_hoca(a.name):
            continue
        c = get_client_for_vb_account(a)
        is_conn = bool(c and c.is_connected())
        if is_conn and a.is_enabled:
            connected_count += 1
        if a.is_enabled:
            enabled_count += 1
        acc_list.append({
            "id": a.id,
            "phone": a.phone,
            "name": a.name or a.phone,
            "source_type": a.source_type,
            "is_enabled": a.is_enabled,
            "is_connected": is_conn,
            "user_id_tg": a.user_id_tg or "",
            "is_forwarder": bool(a.forwarder_account_id),
        })

    chat_list = [
        {
            "id": ch.id,
            "target": ch.target,
            "title": ch.title or ch.target,
            "is_active": ch.is_active,
        }
        for ch in chats
    ]

    return JSONResponse({
        "ok": True,
        "connected_accounts": connected_count,
        "enabled_accounts": enabled_count,
        "total_accounts": len(acc_list),
        "view_limit": int(get_setting(db, "view_limit", "50")),
        "min_delay": float(get_setting(db, "min_delay", "0.5")),
        "max_delay": float(get_setting(db, "max_delay", "2.5")),
        "is_running": get_setting(db, "is_running", "1") == "1",
        "chats": chat_list,
        "accounts": acc_list,
        "logs": list(viewbot_logs)[-50:],
        **viewbot_stats,
    })


@router.post("/viewbot/api/settings")
async def viewbot_save_settings(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    if "view_limit" in data:
        set_setting(db, "view_limit", str(max(1, int(data["view_limit"]))))
    if "min_delay" in data:
        set_setting(db, "min_delay", str(max(0.1, float(data["min_delay"]))))
    if "max_delay" in data:
        set_setting(db, "max_delay", str(max(0.2, float(data["max_delay"]))))
    if "is_running" in data:
        val = "1" if data["is_running"] else "0"
        set_setting(db, "is_running", val)
        vb_log("▶️ Görüntülenme sistemi BAŞLATILDI." if val == "1" else "⏸️ Görüntülenme sistemi DURDURULDU.")
    return JSONResponse({"ok": True, "message": "Ayarlar kaydedildi."})


@router.post("/viewbot/api/chats")
async def viewbot_add_chat(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    raw = str(data.get("target", "")).strip()
    auto_join = bool(data.get("auto_join", True))
    if not raw:
        return JSONResponse({"ok": False, "message": "Geçersiz hedef."}, status_code=400)

    resolved_id = None
    title = None

    # İlk olarak hızlıca hedefi çözümle (tek hesapla)
    active = await get_active_vb_clients()
    invite_match = re.search(r"(?:t\.me/\+|joinchat/)([A-Za-z0-9_-]+)", raw)
    for acc, c in active[:5]:
        try:
            if invite_match:
                res = await c(ImportChatInviteRequest(invite_match.group(1)))
                if hasattr(res, "chats") and res.chats:
                    ch = res.chats[0]
                    cid = str(getattr(ch, "id", ""))
                    if cid and not cid.startswith("-"):
                        cid = f"-100{cid}" if getattr(ch, "megagroup", False) or getattr(ch, "broadcast", False) else f"-{cid}"
                    resolved_id = cid
                    title = getattr(ch, "title", None)
                break
            elif raw.startswith("@") or "t.me/" in raw:
                uname = raw.split("t.me/")[-1].strip("/").split("?")[0]
                ent = await c.get_entity(uname)
                if auto_join:
                    try:
                        await c(JoinChannelRequest(ent))
                    except UserAlreadyParticipantError:
                        pass
                    except Exception:
                        pass
                cid = str(ent.id)
                if cid and not cid.startswith("-"):
                    cid = f"-100{cid}" if getattr(ent, "megagroup", False) or getattr(ent, "broadcast", False) else f"-{cid}"
                resolved_id = cid
                title = getattr(ent, "title", uname)
                break
            else:
                peer_key = int(raw) if raw.lstrip("-").isdigit() else raw
                ent = await c.get_entity(peer_key)
                resolved_id = raw
                title = getattr(ent, "title", raw)
                break
        except UserAlreadyParticipantError:
            break
        except Exception:
            continue

    target_id = resolved_id or raw
    existing = db.query(ViewBotChat).filter(ViewBotChat.target == target_id).first()
    if not existing:
        existing = ViewBotChat(
            target=target_id,
            title=title or target_id,
            raw_input=raw,
            is_active=True,
        )
        db.add(existing)
        db.commit()
        db.refresh(existing)
    else:
        existing.is_active = True
        if title:
            existing.title = title
        db.commit()

    start_watcher_for_chat(existing)

    if auto_join:
        async def _bg_join_all():
            vb_log(f"🚀 {existing.title} için tüm aktif hesapların katılımı başlatıldı...")
            j_cnt, _, _ = await join_target_with_active_accounts(raw)
            vb_log(f"✅ {existing.title} katılımı tamamlandı: {j_cnt} hesap katılmış/erişmiş durumda.")
        asyncio.create_task(_bg_join_all())

    return JSONResponse({
        "ok": True,
        "target": target_id,
        "title": existing.title,
        "message": f"İzleme başlatıldı ({existing.title}). Tüm aktif hesaplar arka planda gruba katılıyor!"
    })


@router.post("/viewbot/api/chats/toggle")
async def viewbot_toggle_chat(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    chat_id = int(data.get("id", 0))
    row = db.query(ViewBotChat).filter(ViewBotChat.id == chat_id).first()
    if row:
        row.is_active = not row.is_active
        db.commit()
        if row.is_active:
            start_watcher_for_chat(row)
        return JSONResponse({"ok": True, "is_active": row.is_active})
    return JSONResponse({"ok": False, "message": "Grup bulunamadı."}, status_code=404)


@router.delete("/viewbot/api/chats")
async def viewbot_del_chat(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    target = str(data.get("target", ""))
    row = db.query(ViewBotChat).filter(ViewBotChat.target == target).first()
    if row:
        db.delete(row)
        db.commit()
    if target in viewbot_watchers:
        viewbot_watchers[target].cancel()
        viewbot_watchers.pop(target, None)
    return JSONResponse({"ok": True})


@router.post("/viewbot/api/boost")
async def viewbot_boost_now(request: Request):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    target = str(data.get("target", ""))
    count = min(20, max(1, int(data.get("count", 5))))
    chat_key = int(target) if target.lstrip("-").isdigit() else target

    active = await get_active_vb_clients()
    for acc, c in active:
        try:
            msgs = await c.get_messages(chat_key, limit=count)
            for m in msgs:
                asyncio.create_task(boost_message_across_accounts(chat_key, m.id))
            return JSONResponse({"ok": True, "message": f"Son {len(msgs)} mesaj için görüntülenme başlatıldı."})
        except Exception:
            continue
    return JSONResponse({"ok": False, "message": "Aktif hesaplardan hiçbiri bu gruba erişemedi."})


@router.post("/viewbot/api/accounts/toggle")
async def viewbot_toggle_account(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    acc_id = int(data.get("id", 0))
    row = db.query(ViewBotAccount).filter(ViewBotAccount.id == acc_id).first()
    if not row:
        return JSONResponse({"ok": False, "message": "Hesap bulunamadı."}, status_code=404)

    row.is_enabled = not row.is_enabled
    db.commit()

    if row.is_enabled and not row.forwarder_account_id:
        asyncio.create_task(connect_single_viewbot_account(row.id))

    return JSONResponse({"ok": True, "is_enabled": row.is_enabled})


@router.post("/viewbot/api/accounts/bulk-toggle")
async def viewbot_bulk_toggle_accounts(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    action = data.get("action", "enable")  # enable / disable
    filter_type = data.get("filter_type", "all")  # all / 50tr / forwarder
    enable_val = action == "enable"

    q = db.query(ViewBotAccount)
    if filter_type in ("50tr", "forwarder", "qr", "manual"):
        q = q.filter(ViewBotAccount.source_type == filter_type)

    rows = q.all()
    count = 0
    for r in rows:
        if is_excluded_hoca(r.name):
            continue
        r.is_enabled = enable_val
        count += 1
        if enable_val and not r.forwarder_account_id:
            asyncio.create_task(connect_single_viewbot_account(r.id))
    db.commit()
    return JSONResponse({"ok": True, "count": count})


@router.post("/viewbot/api/accounts/rename")
async def viewbot_rename_account(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    acc_id = int(data.get("id", 0))
    new_name = str(data.get("name", "")).strip()
    if not new_name:
        return JSONResponse({"ok": False, "message": "İsim boş olamaz."}, status_code=400)
    if is_excluded_hoca(new_name):
        return JSONResponse({"ok": False, "message": "Bu isimde (Hoca) hesap görüntülenme botuna alınamaz."}, status_code=400)

    row = db.query(ViewBotAccount).filter(ViewBotAccount.id == acc_id).first()
    if not row:
        return JSONResponse({"ok": False, "message": "Hesap bulunamadı."}, status_code=404)

    row.name = new_name
    db.commit()
    return JSONResponse({"ok": True, "name": new_name})


@router.post("/viewbot/api/accounts/sync")
async def viewbot_sync_now(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    res = sync_viewbot_accounts(db)
    # Bağlı olmayan izole hesapları bağlamayı tetikle
    isolated_ids = [
        r.id for r in db.query(ViewBotAccount).filter(
            ViewBotAccount.forwarder_account_id == None,
            ViewBotAccount.is_enabled == True,
        ).all()
        if r.id not in viewbot_clients or not viewbot_clients[r.id].is_connected()
    ]
    for vid in isolated_ids:
        asyncio.create_task(connect_single_viewbot_account(vid))
    return JSONResponse({
        "ok": True,
        "message": f"Senkronize edildi (+{res['added_fwd']} Forwarder, +{res['added_50']} 50TR). {len(isolated_ids)} hesap bağlanıyor."
    })


@router.post("/viewbot/api/accounts/add-session")
async def viewbot_add_session(request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    data = await request.json()
    name = str(data.get("name", "")).strip()
    phone = str(data.get("phone", "")).strip() or f"custom_{uuid.uuid4().hex[:6]}"
    sess = str(data.get("session", "")).strip()

    if not sess:
        return JSONResponse({"ok": False, "message": "StringSession boş olamaz."}, status_code=400)
    if is_excluded_hoca(name):
        return JSONResponse({"ok": False, "message": "Hoca isimli hesaplar eklenemez."}, status_code=400)

    client = TelegramClient(StringSession(sess), _api_id, _api_hash)
    try:
        await asyncio.wait_for(client.connect(), timeout=15)
        if not await client.is_user_authorized():
            await client.disconnect()
            return JSONResponse({"ok": False, "message": "Session geçersiz veya süresi dolmuş."}, status_code=400)
        me = await client.get_me()
        tg_phone = f"+{me.phone}" if getattr(me, "phone", None) else phone
        tg_name = name or " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip() or tg_phone

        existing = db.query(ViewBotAccount).filter(ViewBotAccount.phone == tg_phone).first()
        if existing:
            existing.session_string = sess
            existing.name = tg_name
            existing.user_id_tg = str(me.id)
            existing.is_enabled = True
            db.commit()
            viewbot_clients[existing.id] = client
        else:
            new_acc = ViewBotAccount(
                phone=tg_phone,
                name=tg_name,
                session_string=sess,
                user_id_tg=str(me.id),
                source_type="manual",
                is_enabled=True,
            )
            db.add(new_acc)
            db.commit()
            db.refresh(new_acc)
            viewbot_clients[new_acc.id] = client

        return JSONResponse({"ok": True, "message": f"{tg_name} ({tg_phone}) başarıyla eklendi!"})
    except Exception as exc:
        try:
            await client.disconnect()
        except Exception:
            pass
        return JSONResponse({"ok": False, "message": f"Bağlantı hatası: {exc}"}, status_code=400)


@router.delete("/viewbot/api/accounts/{acc_id}")
async def viewbot_delete_account(acc_id: int, request: Request, db: Session = Depends(get_db)):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    row = db.query(ViewBotAccount).filter(ViewBotAccount.id == acc_id).first()
    if not row:
        return JSONResponse({"ok": False, "message": "Bulunamadı"}, status_code=404)

    if row.forwarder_account_id:
        # Forwarder hesabı ASLA silinmez; sadece görüntülenme botunda devre dışı bırakılır!
        row.is_enabled = False
        db.commit()
        return JSONResponse({"ok": True, "message": "Forwarder hesabı görüntülenme botundan çıkarıldı (Forwarder'a dokunulmadı)."})

    if row.id in viewbot_clients:
        try:
            await viewbot_clients[row.id].disconnect()
        except Exception:
            pass
        viewbot_clients.pop(row.id, None)
    db.delete(row)
    db.commit()
    return JSONResponse({"ok": True, "message": "Hesap görüntülenme botundan kaldırıldı."})


@router.post("/viewbot/api/qr/start")
async def viewbot_qr_start(request: Request):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    qr_id = str(uuid.uuid4())
    client = TelegramClient(StringSession(), _api_id, _api_hash)
    await client.connect()
    qr_login = await client.qr_login()

    img = qrcode.make(qr_login.url)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    b64 = base64.b64encode(buf.getvalue()).decode()
    viewbot_qr_jobs[qr_id] = {"status": "waiting"}

    async def wait_qr() -> None:
        try:
            await qr_login.wait(timeout=120)
            me = await client.get_me()
            phone = f"+{me.phone}" if getattr(me, "phone", None) else f"id_{me.id}"
            tg_name = " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip() or phone
            if is_excluded_hoca(tg_name):
                await client.disconnect()
                viewbot_qr_jobs[qr_id] = {"status": "error", "error": "Hoca isimli hesap eklenemez."}
                return

            sess_str = client.session.save()
            with SessionLocal() as db:
                existing = db.query(ViewBotAccount).filter(ViewBotAccount.phone == phone).first()
                if existing:
                    existing.session_string = sess_str
                    existing.name = tg_name
                    existing.user_id_tg = str(me.id)
                    existing.is_enabled = True
                    db.commit()
                    viewbot_clients[existing.id] = client
                else:
                    new_acc = ViewBotAccount(
                        phone=phone,
                        name=tg_name,
                        session_string=sess_str,
                        user_id_tg=str(me.id),
                        source_type="qr",
                        is_enabled=True,
                    )
                    db.add(new_acc)
                    db.commit()
                    db.refresh(new_acc)
                    viewbot_clients[new_acc.id] = client

            viewbot_qr_jobs[qr_id] = {"status": "ok", "phone": phone, "name": tg_name}
        except Exception as exc:
            viewbot_qr_jobs[qr_id] = {"status": "error", "error": str(exc)}
            try:
                await client.disconnect()
            except Exception:
                pass

    asyncio.create_task(wait_qr())
    return JSONResponse({"qr_id": qr_id, "qr_data_url": f"data:image/png;base64,{b64}"})


@router.get("/viewbot/api/qr/status")
async def viewbot_qr_status(request: Request, qr_id: str = ""):
    if not check_viewbot_auth(request):
        return JSONResponse({"ok": False, "error": "Yetkisiz"}, status_code=401)
    return JSONResponse(viewbot_qr_jobs.get(qr_id, {"status": "error", "error": "Bulunamadı"}))
