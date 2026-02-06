import os
import re
import time
import math
import asyncio
from dataclasses import dataclass
from typing import Optional, Dict, Any, Tuple, List

import aiohttp
import aiosqlite
import discord
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone

# =====================
# ENV LADEN
# =====================
load_dotenv()

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
HYPIXEL_API_KEY = os.getenv("HYPIXEL_API_KEY")
NOTIFY_CHANNEL_ID = int(os.getenv("NOTIFY_CHANNEL_ID", "0"))
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "120"))

if not DISCORD_TOKEN or not HYPIXEL_API_KEY or NOTIFY_CHANNEL_ID == 0:
    raise SystemExit("❌ .env fehlt oder ist falsch ausgefüllt")

DB_PATH = "tracker.db"
HYPIXEL_BASE = "https://api.hypixel.net/v2"
MOJANG_UUID_URL = "https://api.mojang.com/users/profiles/minecraft/{}"

intents = discord.Intents.default()

# =====================
# HILFSFUNKTIONEN
# =====================
def clean_ign(ign: str) -> str:
    ign = ign.strip()
    if not re.fullmatch(r"[A-Za-z0-9_]{1,16}", ign):
        raise ValueError("Ungültiger Minecraft-Name (nur A-Z, 0-9, _ ; max 16)")
    return ign

def ms_to_ts(ms: Optional[int]) -> str:
    if not ms:
        return "—"
    unix = int(ms / 1000)
    return f"<t:{unix}:R>"

def fmt_dur(seconds: int) -> str:
    if seconds < 0:
        seconds = 0
    h = seconds // 3600
    m = (seconds % 3600) // 60
    s = seconds % 60
    if h > 0:
        return f"{h}h {m:02d}min"
    if m > 0:
        return f"{m}min {s:02d}s"
    return f"{s}s"

def local_tzinfo():
    # nimmt System-Zeitzone
    return datetime.now().astimezone().tzinfo or timezone.utc

def day_bounds_local(day_offset: int = 0) -> Tuple[int, int]:
    """
    Returns (start_ms, end_ms) for local day. day_offset=0 => heute,
    -1 => gestern, etc.
    """
    tz = local_tzinfo()
    now = datetime.now(tz)
    d = (now.date() + timedelta(days=day_offset))
    start = datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=tz)
    end = start + timedelta(days=1)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)

def clip_duration_ms(start_ms: int, end_ms: int, win_start_ms: int, win_end_ms: int) -> int:
    s = max(start_ms, win_start_ms)
    e = min(end_ms, win_end_ms)
    return max(0, e - s)

def hypixel_network_level_from_exp(exp: float) -> float:
    # bekannte Hypixel-Formel (approx)
    # level = (sqrt(2*exp + 30625) - 175) / 50
    return (math.sqrt(2.0 * exp + 30625.0) - 175.0) / 50.0

@dataclass
class PlayerSnapshot:
    uuid: str
    ign: str
    last_login: Optional[int]
    last_logout: Optional[int]

    def is_online(self) -> Optional[bool]:
        if self.last_login is None or self.last_logout is None:
            return None
        return self.last_login > self.last_logout

# =====================
# HYPIXEL CLIENT
# =====================
class HypixelClient:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))

    async def close(self):
        if self.session is not None:
            await self.session.close()

    async def mojang_uuid(self, ign: str) -> str:
        if self.session is None:
            raise RuntimeError("HTTP session ist nicht gestartet")
        async with self.session.get(MOJANG_UUID_URL.format(ign)) as r:
            if r.status in (204, 404):
                raise ValueError("IGN nicht gefunden (Mojang)")
            if r.status != 200:
                raise RuntimeError(f"Mojang HTTP {r.status}")
            data = await r.json(content_type=None)

        raw = data["id"]  # uuid ohne dashes
        return f"{raw[:8]}-{raw[8:12]}-{raw[12:16]}-{raw[16:20]}-{raw[20:]}"

    async def player(self, uuid: str) -> Dict[str, Any]:
        if self.session is None:
            raise RuntimeError("HTTP session ist nicht gestartet")
        async with self.session.get(
            f"{HYPIXEL_BASE}/player",
            params={"key": HYPIXEL_API_KEY, "uuid": uuid},
        ) as r:
            data = await r.json(content_type=None)

        if r.status == 429:
            raise RuntimeError("Hypixel Rate-Limit (429). POLL_SECONDS höher setzen.")
        if r.status >= 400:
            raise RuntimeError(f"Hypixel HTTP {r.status}: {data}")
        if not data.get("success"):
            raise RuntimeError(f"Hypixel API Fehler: {data}")
        return data

    async def guild_by_player(self, uuid: str) -> Dict[str, Any]:
        if self.session is None:
            raise RuntimeError("HTTP session ist nicht gestartet")
        async with self.session.get(
            f"{HYPIXEL_BASE}/guild",
            params={"key": HYPIXEL_API_KEY, "player": uuid},
        ) as r:
            data = await r.json(content_type=None)

        if r.status == 429:
            raise RuntimeError("Hypixel Rate-Limit (429). POLL_SECONDS höher setzen.")
        if r.status >= 400:
            raise RuntimeError(f"Hypixel HTTP {r.status}: {data}")
        if not data.get("success"):
            raise RuntimeError(f"Hypixel API Fehler: {data}")
        return data

# =====================
# DATABASE
# =====================
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS watchlist(
                ign TEXT PRIMARY KEY,
                uuid TEXT NOT NULL
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS snapshots(
                ign TEXT PRIMARY KEY,
                uuid TEXT NOT NULL,
                last_login INTEGER,
                last_logout INTEGER,
                updated_at INTEGER
            )
        """)
        # Sessions: start_ms unique per player (Party-ähnliche Infos gibt es NICHT)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS sessions(
                ign TEXT NOT NULL,
                start_ms INTEGER NOT NULL,
                end_ms INTEGER,
                PRIMARY KEY (ign, start_ms)
            )
        """)
        await db.commit()

async def get_prev_state(ign: str) -> Tuple[Optional[int], Optional[int], Optional[bool]]:
    async with aiosqlite.connect(DB_PATH) as db:
        row = await db.execute_fetchone("SELECT last_login, last_logout FROM snapshots WHERE ign=?", (ign,))
    if not row:
        return None, None, None
    last_login, last_logout = row
    if last_login is None or last_logout is None:
        return last_login, last_logout, None
    return last_login, last_logout, (last_login > last_logout)

async def upsert_snapshot(snap: PlayerSnapshot):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO snapshots(ign, uuid, last_login, last_logout, updated_at)
            VALUES(?,?,?,?,?)
            ON CONFLICT(ign) DO UPDATE SET
                uuid=excluded.uuid,
                last_login=excluded.last_login,
                last_logout=excluded.last_logout,
                updated_at=excluded.updated_at
        """, (snap.ign, snap.uuid, snap.last_login, snap.last_logout, int(time.time())))
        await db.commit()

async def open_session_if_needed(ign: str, start_ms: int):
    # Insert session with end_ms NULL (ignore if already exists)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT OR IGNORE INTO sessions(ign, start_ms, end_ms)
            VALUES(?, ?, NULL)
        """, (ign, start_ms))
        await db.commit()

async def close_last_open_session(ign: str, end_ms: int):
    # close the latest session with end_ms NULL
    async with aiosqlite.connect(DB_PATH) as db:
        row = await db.execute_fetchone("""
            SELECT start_ms FROM sessions
            WHERE ign=? AND end_ms IS NULL
            ORDER BY start_ms DESC
            LIMIT 1
        """, (ign,))
        if row:
            start_ms = row[0]
            await db.execute("""
                UPDATE sessions
                SET end_ms=?
                WHERE ign=? AND start_ms=? AND end_ms IS NULL
            """, (end_ms, ign, start_ms))
            await db.commit()

async def fetch_sessions(ign: str, start_ms: int, end_ms: int) -> List[Tuple[int, int]]:
    async with aiosqlite.connect(DB_PATH) as db:
        rows = await db.execute_fetchall("""
            SELECT start_ms, COALESCE(end_ms, ?) AS end_ms
            FROM sessions
            WHERE ign=? AND start_ms < ? AND COALESCE(end_ms, ?) > ?
            ORDER BY start_ms ASC
        """, (int(time.time()*1000), ign, end_ms, int(time.time()*1000), start_ms))
    return [(int(a), int(b)) for a, b in rows]

# =====================
# STATS HELPERS
# =====================
def get_bedwars_stats(player_obj: Dict[str, Any]) -> Dict[str, int]:
    stats = player_obj.get("stats") or {}
    bw = stats.get("Bedwars") or stats.get("BedWars") or {}
    keys = {
        "Wins": "wins_bedwars",
        "Final Kills": "final_kills_bedwars",
        "Beds Broken": "beds_broken_bedwars",
        "Kills": "kills_bedwars",
    }
    out = {}
    for label, k in keys.items():
        out[label] = int(bw.get(k, 0) or 0)
    return out

def get_skywars_stats(player_obj: Dict[str, Any]) -> Dict[str, int]:
    stats = player_obj.get("stats") or {}
    sw = stats.get("SkyWars") or {}
    keys = {
        "Level": "levelFormatted",  # oft string; wir zeigen es extra
        "Wins": "wins",
        "Kills": "kills",
        "Deaths": "deaths",
    }
    out = {}
    # Level kann string sein -> separat
    lvl = sw.get("levelFormatted")
    out["_level_str"] = lvl if isinstance(lvl, str) else ""
    for label, k in keys.items():
        if label == "Level":
            continue
        out[label] = int(sw.get(k, 0) or 0)
    return out

def get_duels_stats(player_obj: Dict[str, Any]) -> Dict[str, int]:
    stats = player_obj.get("stats") or {}
    du = stats.get("Duels") or {}
    keys = {
        "Wins": "wins",
        "Losses": "losses",
        "Kills": "kills",
        "Deaths": "deaths",
        "Best WS": "best_overall_winstreak",
    }
    out = {}
    for label, k in keys.items():
        out[label] = int(du.get(k, 0) or 0)
    return out

# =====================
# DISCORD BOT
# =====================
class TrackerBot(discord.Client):
    def __init__(self):
        super().__init__(intents=intents)
        self.tree = app_commands.CommandTree(self)
        self.httpc = HypixelClient()

    async def setup_hook(self):
        await self.httpc.start()
        await init_db()
        await self.tree.sync()
        self.poll_watchlist.start()

    async def close(self):
        self.poll_watchlist.cancel()
        await self.httpc.close()
        await super().close()

    @tasks.loop(seconds=POLL_SECONDS)
    async def poll_watchlist(self):
        channel = self.get_channel(NOTIFY_CHANNEL_ID)
        if channel is None:
            return

        async with aiosqlite.connect(DB_PATH) as db:
            rows = await db.execute_fetchall("SELECT ign, uuid FROM watchlist")

        if not rows:
            return

        for ign, uuid in rows:
            try:
                prev_login, prev_logout, prev_online = await get_prev_state(ign)

                pdata = await self.httpc.player(uuid)
                p = pdata.get("player") or {}
                snap = PlayerSnapshot(
                    uuid=uuid,
                    ign=ign,
                    last_login=p.get("lastLogin"),
                    last_logout=p.get("lastLogout"),
                )

                now_online = snap.is_online()

                # Session-Tracking nur wenn beide states bekannt + change
                changed = (
                    prev_online is not None and now_online is not None and prev_online != now_online
                )

                # Persist snapshot
                await upsert_snapshot(snap)

                if changed:
                    if now_online:
                        # online geworden -> session starten mit last_login
                        if snap.last_login:
                            await open_session_if_needed(ign, int(snap.last_login))
                        await channel.send(
                            f"🟢 **{ign}** ist jetzt online\n"
                            f"Online seit: {ms_to_ts(snap.last_login)}"
                        )
                    else:
                        # offline geworden -> letzte offene session schließen mit last_logout
                        if snap.last_logout:
                            await close_last_open_session(ign, int(snap.last_logout))
                        await channel.send(
                            f"🔴 **{ign}** ist jetzt offline\n"
                            f"Zuletzt online: {ms_to_ts(snap.last_logout)}"
                        )

            except Exception:
                pass

            await asyncio.sleep(1.0)

bot = TrackerBot()

# =====================
# SLASH COMMANDS
# =====================
@bot.tree.command(name="watch_add", description="Spieler zur Watchlist hinzufügen (Online/Offline Tracking).")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def watch_add(interaction: discord.Interaction, ign: str):
    await interaction.response.defer(ephemeral=True)
    try:
        ign = clean_ign(ign)
        uuid = await bot.httpc.mojang_uuid(ign)

        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("INSERT OR REPLACE INTO watchlist(ign, uuid) VALUES(?,?)", (ign, uuid))
            await db.commit()

        await interaction.followup.send(f"✅ **{ign}** wird jetzt getrackt.", ephemeral=True)
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}", ephemeral=True)

@bot.tree.command(name="watch_remove", description="Spieler aus der Watchlist entfernen.")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def watch_remove(interaction: discord.Interaction, ign: str):
    await interaction.response.defer(ephemeral=True)
    try:
        ign = clean_ign(ign)
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("DELETE FROM watchlist WHERE ign=?", (ign,))
            await db.commit()
        await interaction.followup.send(f"🗑️ **{ign}** entfernt.", ephemeral=True)
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}", ephemeral=True)

@bot.tree.command(name="watch_list", description="Watchlist anzeigen.")
async def watch_list(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    async with aiosqlite.connect(DB_PATH) as db:
        rows = await db.execute_fetchall("SELECT ign FROM watchlist ORDER BY ign ASC")
    if not rows:
        await interaction.followup.send("Watchlist ist leer.", ephemeral=True)
        return
    txt = "\n".join(f"• {r[0]}" for r in rows)
    await interaction.followup.send(f"**Watchlist:**\n{txt}", ephemeral=True)

@bot.tree.command(name="player", description="Online-Status + lastLogin/lastLogout anzeigen (safe).")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def player(interaction: discord.Interaction, ign: str):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        uuid = await bot.httpc.mojang_uuid(ign)
        pdata = await bot.httpc.player(uuid)
        p = pdata.get("player") or {}

        last_login = p.get("lastLogin")
        last_logout = p.get("lastLogout")
        online = (last_login is not None and last_logout is not None and last_login > last_logout)

        await interaction.followup.send(
            f"**{ign}** ist {'🟢 online' if online else '🔴 offline'}\n"
            f"Letzter Login: {ms_to_ts(last_login)}\n"
            f"Letzter Logout: {ms_to_ts(last_logout)}"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

@bot.tree.command(name="guild", description="Guild + Rolle (falls vorhanden).")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def guild(interaction: discord.Interaction, ign: str):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        uuid = await bot.httpc.mojang_uuid(ign)

        gdata = await bot.httpc.guild_by_player(uuid)
        g = gdata.get("guild")
        if not g:
            await interaction.followup.send(f"**{ign}** ist in keiner Guild (oder nicht sichtbar).")
            return

        gname = g.get("name", "—")
        tag = g.get("tag", "")
        tag_txt = f" [{tag}]" if tag else ""

        role = "—"
        for m in (g.get("members") or []):
            if (m.get("uuid") or "").lower() == uuid.lower():
                role = m.get("rank") or "—"
                break

        await interaction.followup.send(
            f"**Guild:** {gname}{tag_txt}\n"
            f"**Spieler:** {ign}\n"
            f"**Rolle:** {role}"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /today ----------
@bot.tree.command(name="today", description="Wie lange war ein Spieler heute online (aus Sessions, Watchlist empfohlen).")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def today(interaction: discord.Interaction, ign: str):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        start_ms, end_ms = day_bounds_local(0)
        sessions = await fetch_sessions(ign, start_ms, end_ms)

        total_ms = 0
        clipped = []
        for s, e in sessions:
            d = clip_duration_ms(s, e, start_ms, end_ms)
            total_ms += d
            clipped.append(d)

        await interaction.followup.send(
            f"⏱️ **{ign}** war heute insgesamt **{fmt_dur(int(total_ms/1000))}** online\n"
            f"Sessions heute: **{len(sessions)}**"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /history ----------
@bot.tree.command(name="history", description="Online-Historie (heute/gestern) aus Sessions.")
@app_commands.describe(ign="Minecraft Name (IGN)", day="heute oder gestern")
async def history(interaction: discord.Interaction, ign: str, day: str = "heute"):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        day = day.strip().lower()
        offset = 0 if day in ("heute", "today") else -1 if day in ("gestern", "yesterday") else 0
        start_ms, end_ms = day_bounds_local(offset)
        sessions = await fetch_sessions(ign, start_ms, end_ms)

        if not sessions:
            await interaction.followup.send(f"📅 **{ign}** hat {day} keine Sessions (oder noch nicht getrackt).")
            return

        lines = []
        for i, (s, e) in enumerate(sessions[:10], start=1):
            dur = fmt_dur(int(clip_duration_ms(s, e, start_ms, end_ms)/1000))
            # show clock times local
            tz = local_tzinfo()
            s_dt = datetime.fromtimestamp(s/1000, tz)
            e_dt = datetime.fromtimestamp(e/1000, tz)
            lines.append(f"{i}. **{s_dt:%H:%M} – {e_dt:%H:%M}** ({dur})")

        await interaction.followup.send(
            f"🗓️ **Online-Verlauf – {ign} ({day})**\n" + "\n".join(lines)
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /streak ----------
@bot.tree.command(name="streak", description="Sessions heute: Anzahl, längste Session, Gesamtzeit.")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def streak(interaction: discord.Interaction, ign: str):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        start_ms, end_ms = day_bounds_local(0)
        sessions = await fetch_sessions(ign, start_ms, end_ms)

        total_ms = 0
        longest_ms = 0
        for s, e in sessions:
            d = clip_duration_ms(s, e, start_ms, end_ms)
            total_ms += d
            if d > longest_ms:
                longest_ms = d

        await interaction.followup.send(
            f"🔥 **{ign} – heute**\n"
            f"• Online gegangen: **{len(sessions)}×**\n"
            f"• Gesamtzeit: **{fmt_dur(int(total_ms/1000))}**\n"
            f"• Längste Session: **{fmt_dur(int(longest_ms/1000))}**"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /rank ----------
@bot.tree.command(name="rank", description="Rank + Network-Level anzeigen.")
@app_commands.describe(ign="Minecraft Name (IGN)")
async def rank(interaction: discord.Interaction, ign: str):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        uuid = await bot.httpc.mojang_uuid(ign)
        pdata = await bot.httpc.player(uuid)
        p = pdata.get("player") or {}

        rank_raw = p.get("newPackageRank") or p.get("packageRank") or "NONE"
        exp = float(p.get("networkExp", 0) or 0)
        lvl = hypixel_network_level_from_exp(exp)

        await interaction.followup.send(
            f"🎖️ **{ign}**\n"
            f"• Rank (raw): **{rank_raw}**\n"
            f"• Network Level: **{lvl:.2f}**"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /stats ----------
@bot.tree.command(name="stats", description="Stats anzeigen (bedwars/skywars/duels).")
@app_commands.describe(ign="Minecraft Name (IGN)", mode="bedwars | skywars | duels")
async def stats(interaction: discord.Interaction, ign: str, mode: str = "bedwars"):
    await interaction.response.defer()
    try:
        ign = clean_ign(ign)
        mode = mode.strip().lower()
        uuid = await bot.httpc.mojang_uuid(ign)
        pdata = await bot.httpc.player(uuid)
        p = pdata.get("player") or {}

        if mode in ("bedwars", "bw"):
            bw = get_bedwars_stats(p)
            await interaction.followup.send(
                f"🛏️ **BedWars – {ign}**\n"
                f"• Wins: **{bw['Wins']}**\n"
                f"• Final Kills: **{bw['Final Kills']}**\n"
                f"• Beds Broken: **{bw['Beds Broken']}**\n"
                f"• Kills: **{bw['Kills']}**"
            )
            return

        if mode in ("skywars", "sw"):
            sw = get_skywars_stats(p)
            lvl_str = sw.get("_level_str", "")
            extra = f"\n• Level: **{lvl_str}**" if lvl_str else ""
            await interaction.followup.send(
                f"☁️ **SkyWars – {ign}**"
                f"{extra}\n"
                f"• Wins: **{sw['Wins']}**\n"
                f"• Kills: **{sw['Kills']}**\n"
                f"• Deaths: **{sw['Deaths']}**"
            )
            return

        if mode in ("duels", "duel"):
            du = get_duels_stats(p)
            await interaction.followup.send(
                f"⚔️ **Duels – {ign}**\n"
                f"• Wins / Losses: **{du['Wins']} / {du['Losses']}**\n"
                f"• Kills / Deaths: **{du['Kills']} / {du['Deaths']}**\n"
                f"• Best WS: **{du['Best WS']}**"
            )
            return

        await interaction.followup.send("❌ Mode unbekannt. Nutze: bedwars | skywars | duels")
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# ---------- NEW: /compare ----------
@bot.tree.command(name="compare", description="Vergleicht zwei Spieler (BedWars basics).")
@app_commands.describe(ign1="Spieler 1", ign2="Spieler 2")
async def compare(interaction: discord.Interaction, ign1: str, ign2: str):
    await interaction.response.defer()
    try:
        ign1 = clean_ign(ign1)
        ign2 = clean_ign(ign2)

        uuid1 = await bot.httpc.mojang_uuid(ign1)
        uuid2 = await bot.httpc.mojang_uuid(ign2)

        p1 = (await bot.httpc.player(uuid1)).get("player") or {}
        p2 = (await bot.httpc.player(uuid2)).get("player") or {}

        bw1 = get_bedwars_stats(p1)
        bw2 = get_bedwars_stats(p2)

        await interaction.followup.send(
            f"⚔️ **Vergleich – BedWars**\n"
            f"**{ign1}** vs **{ign2}**\n\n"
            f"Wins: **{bw1['Wins']}** vs **{bw2['Wins']}**\n"
            f"Final Kills: **{bw1['Final Kills']}** vs **{bw2['Final Kills']}**\n"
            f"Beds Broken: **{bw1['Beds Broken']}** vs **{bw2['Beds Broken']}**\n"
            f"Kills: **{bw1['Kills']}** vs **{bw2['Kills']}**"
        )
    except Exception as e:
        await interaction.followup.send(f"❌ Fehler: {e}")

# =====================
# START
# =====================
bot.run(DISCORD_TOKEN)
