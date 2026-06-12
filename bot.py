# This example requires the 'message_content' intent.

import os
import json
import threading
from typing import Optional, List

from dotenv import load_dotenv
import discord
import uvicorn
import httpx

from app.bridge import attach_embed
from app.main import app  # unsere FastAPI-App
from app.helper import client_from_env, RobloxDataStoreClient

load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN fehlt in .env")

# Roblox Open Cloud (Messaging Service)
ROBLOX_API_KEY = os.getenv("ROBLOX_API_KEY")
ROBLOX_UNIVERSE_ID = os.getenv("ROBLOX_UNIVERSE_ID")
ROBLOX_TOPIC = os.getenv("ROBLOX_TOPIC", "discord_bridge")

# Allowed role IDs for interaction
ALLOWED_ROLE_IDS = {
    1307443122791256164,  # Convert to set for O(1) lookup
    1307443331235844297,
    1308949099617452104,
    1307443773953019904,
    1405914471590920298,
}

# ====== INTENTS & CLIENT ======
intents = discord.Intents.default()
intents.message_content = True  # Für Text-Trigger wie $demo
client = discord.Client(intents=intents)

_ds_client = None

# ====== Helper: Permission & Roblox publish ======
def get_ds():
    global _ds_client
    if _ds_client is None:
        try:
            _ds_client = client_from_env()
            print("[DS] Client ready")
        except Exception as e:
            print("[DS] Disabled / not configured:", e)
            _ds_client = False  # Marker: bewusst aus
    return _ds_client if _ds_client is not False else None

async def ds_update_status(unique_id: str, *, status: str, approved: bool | None = None, declined: bool | None = None, canceled: bool | None = None, decline_reason: str | None = None, patch: dict | None = None) -> None:
    ds = get_ds()
    if not ds:
        print("NO DS")
        return  # DS ist optional; kein Hard-Fail
    try:
        await ds.update_reservation_status(
            unique_id,
            status=status,
            approved=approved,
            declined=declined,
            canceled=canceled,
            decline_reason=decline_reason,
            patch=patch,
        )
        print(f"[DS] update {unique_id} -> {status}")
    except KeyError:
        # Falls der Eintrag (unerwartet) noch nicht existiert, nicht crashen
        print(f"[DS] not found: {unique_id} (skip)")
    except Exception as e:
        print(f"[DS] update failed: {e}")


def _normalize_options(options):
    out = []
    if not options:
        return out
    try:
        import discord
        SelectOption = discord.SelectOption
    except Exception:
        SelectOption = None

    for o in options:
        if SelectOption and isinstance(o, SelectOption):
            out.append(o.value or o.label or "")
        else:
            out.append(str(o))
    return out

async def ds_save_message_state(unique_id: str, *, channel_id: int, message_id: int,
                                view: str, options: list | None, meta: dict | None):
    ds = get_ds()
    if not ds:
        return
    try:
        safe_options = _normalize_options(options)
        safe_meta = {}
        if isinstance(meta, dict):
            # nur primitive Typen reinlassen
            for k, v in meta.items():
                if isinstance(v, (str, int, float, bool)) or v is None:
                    safe_meta[k] = v
                else:
                    safe_meta[k] = str(v)

        await ds.patch_in_index(unique_id, {
            "message": {
                "channel_id": str(channel_id),
                "message_id": str(message_id),
                "view": view,                 # "accept_decline" | "cancel_only" | "final"
                "options": safe_options,
                "meta": safe_meta,
            }
        })
        print(f"[DS] message state saved: {unique_id} -> {view}")
    except Exception as e:
        print("[DS] save message state failed:", e)

def meta_unique_id(meta: dict | None) -> str | None:
    if not meta: 
        return None
    uid = meta.get("uniqueId") or meta.get("unique_id")
    return str(uid) if uid else None

def user_allowed(user: discord.abc.User) -> bool:
    if not isinstance(user, discord.Member):
        return False  # User must be a guild member to have roles
    
    # Check if user has any of the allowed roles
    return any(role.id in ALLOWED_ROLE_IDS for role in user.roles)

async def publish_to_roblox(payload: dict) -> tuple[bool, str]:
    """
    Previously this sent the payload to the Roblox Messaging Service.
    Now we persist a simple voicemail message into a Roblox DataStore named
    'voicemails_upsi'. The desired structure is an entry (key: 'voicemails_map')
    whose value is a mapping { "<playerId>": "message" }.

    Returns (ok, info)
    """
    # Basic preflight checks
    if not ROBLOX_API_KEY or not ROBLOX_UNIVERSE_ID:
        return (False, "Roblox DataStore not configured (ROBLOX_API_KEY/ROBLOX_UNIVERSE_ID)")

    # Determine target player id from payload.meta (allow meta.ownerId, owner_id, or parse meta.player like 'Name (12345)')
    meta = payload.get("meta") if isinstance(payload, dict) else None
    player_id = None
    if isinstance(meta, dict):
        player_id = meta.get("ownerId") or meta.get("owner_id") or meta.get("owner")
        if not player_id and meta.get("player"):
            import re
            m = re.search(r"\((\d+)\)", str(meta.get("player")))
            if m:
                player_id = int(m.group(1))

    # If we don't have a numeric player id, we cannot save the voicemail in the requested structure
    if not player_id:
        return (False, "no player id found in payload.meta; cannot save voicemail")

    # Build a human-readable message string with date info from meta.
    msg_text = None
    date_str = None
    if isinstance(meta, dict):
        # Try to get date from questions data in meta
        questions = meta.get("questions", {})
        if isinstance(questions, dict):
            date_str = questions.get("exactDate") or questions.get("day")

    if not date_str:
        date_str = "requested date"  # fallback if no date found

    if isinstance(payload, dict):
        action_type = payload.get("type")
        if action_type == "decline" and payload.get("reason"):
            msg_text = f"Reservation on {date_str} has been declined for {payload['reason']}"
        elif action_type == "accept":
            location = payload.get('choice', 'unknown location')
            msg_text = f"Reservation on {date_str} has been accepted for {location}"
        elif action_type == "cancel" and payload.get("reason"):
            msg_text = f"Reservation on {date_str} has been canceled for {payload['reason']}"
        else:
            # Unexpected payload format - fall back to compact JSON
            try:
                msg_text = json.dumps(payload, separators=(',', ':'), ensure_ascii=False)
            except Exception:
                msg_text = str(payload)

    # Final sanity
    if not msg_text:
        msg_text = "(empty)"

    # Use a dedicated DataStore client for the 'voicemails_upsi' datastore name
    try:
        ds = RobloxDataStoreClient(api_key=ROBLOX_API_KEY, universe_id=ROBLOX_UNIVERSE_ID, datastore_name="voicemails_upsi")
    except Exception as e:
        return (False, f"failed to create DataStore client: {e}")

    entry_key = "voicemails_map"
    retries = 3
    for attempt in range(retries):
        try:
            current, etag = await ds.get_entry(entry_key)
            if current is None:
                current = {}
            # Defensive: if DataStore contains a non-dict (e.g. list), coerce to dict
            if not isinstance(current, dict):
                print(f"[DS] Warning: entry {entry_key} has unexpected type {type(current).__name__}, coercing to dict and overwriting")
                current = {}
            # Ensure keys are strings
            current[str(player_id)] = msg_text
            await ds.set_entry(entry_key, current, etag=etag)
            return (True, "saved")
        except httpx.HTTPStatusError as e:
            # 412 -> ETag mismatch; retry
            if e.response.status_code == 412 and attempt < retries - 1:
                continue
            return (False, f"HTTP error: {e.response.status_code} {e.text}")
        except Exception as e:
            # For transient errors, retry a couple times
            if attempt < retries - 1:
                continue
            return (False, f"exception: {e!s}")
    return (False, "failed after retries")


# ====== CANCEL-ONLY VIEW (nach Abschluss) ======
class CancelOnlyView(discord.ui.View):
    def __init__(self, origin_message_id: int, origin_channel_id: int, meta: dict | None = None, timeout: float | None = None):
        super().__init__(timeout=timeout)  # => None = persistent
        self.origin_message_id = origin_message_id
        self.origin_channel_id = origin_channel_id
        self.meta = meta

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, custom_id="btn_cancel")
    async def on_cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not user_allowed(interaction.user):
            await interaction.response.send_message("You don't have permission to interact with this item. ❌", ephemeral=True)
            return
        await interaction.response.send_modal(
            DeclineReasonModal(kind="cancel",
                               origin_message_id=self.origin_message_id,
                               origin_channel_id=self.origin_channel_id,
                               meta=self.meta)
        )

# ====== DYNAMIC SELECT ======
class DynamicSelect(discord.ui.Select):
    def __init__(self, options: list[str], context_label: str, origin_message_id: int, origin_channel_id: int, meta: dict | None):
        select_options = [discord.SelectOption(label=o, value=o) for o in options]
        super().__init__(placeholder="Pick one of the options …", min_values=1, max_values=1, options=select_options)
        self.context_label = context_label
        self.origin_message_id = origin_message_id
        self.origin_channel_id = origin_channel_id
        self.meta = meta

    async def callback(self, interaction: discord.Interaction):
        if not user_allowed(interaction.user):
            await interaction.response.send_message("You don't have permission to interact with this item. ❌", ephemeral=True)
            return

        choice = self.values[0]
        # Try to update the original message embed to show the selected location,
        # then acknowledge the interaction ephemerally. If editing fails, fall back
        # to editing the interaction's message.
        try:
            chan = interaction.client.get_channel(self.origin_channel_id) or await interaction.client.fetch_channel(self.origin_channel_id)
            orig_msg = await chan.fetch_message(self.origin_message_id)

            if orig_msg.embeds:
                base = orig_msg.embeds[0].to_dict()
            else:
                # Create a minimal embed base if none exists
                base = {"title": orig_msg.content or None, "description": None, "fields": []}

            # Filter out any existing 'Selected Location' field
            existing_fields = [f for f in base.get("fields", []) if f.get("name") != "Selected Location"]
            # Append the selected location field
            existing_fields.append({"name": "Selected Location", "value": str(choice), "inline": False})
            base["fields"] = existing_fields

            updated_embed = discord.Embed.from_dict(base)
            # Remove interactive view (we'll attach CancelOnlyView below)
            await orig_msg.edit(embed=updated_embed, view=None)

            await interaction.response.send_message(
                content=f"**{interaction.user.display_name}** selected **{choice}** (with **{self.context_label}**). ✅",
                ephemeral=True,
            )
        except Exception as e:
            print("[Update embed] failed:", e)
            # Fallback to editing the interaction message (as before)
            await interaction.response.edit_message(
                content=f"**{interaction.user.display_name}** selected **{choice}** (with **{self.context_label}**). ✅",
                view=None
            )

        payload = {
            "type": "accept",
            "choice": choice,
            "discord": {
                "user_id": str(interaction.user.id),
                "username": interaction.user.name,
                "guild_id": str(interaction.guild.id) if interaction.guild else None,
                "channel_id": str(self.origin_channel_id),
                "message_id": str(self.origin_message_id),
            },
            "meta": self.meta,
        }
        ok, info = await publish_to_roblox(payload)
        if not ok:
            print("[Roblox publish] failed:", info)

        if self.meta and self.meta.get("uniqueId"):
            await ds_update_status(
                self.meta["uniqueId"],
                status="accepted",
                approved=True,
                declined=False,
                patch={
                    "acceptedChoice": choice,
                    "acceptedByDiscordUser": str(interaction.user.id),
                },
            )

        try:
            chan = interaction.client.get_channel(self.origin_channel_id) or await interaction.client.fetch_channel(self.origin_channel_id)
            msg = await chan.fetch_message(self.origin_message_id)
            cov = CancelOnlyView(origin_message_id=self.origin_message_id,
                                 origin_channel_id=self.origin_channel_id,
                                 meta=self.meta,
                                 timeout=None)
            await msg.edit(view=cov)
            interaction.client.add_view(cov, message_id=msg.id)
        except Exception as e:
            print("[Edit to CancelOnlyView] failed:", e)

        opt_strings = [ (opt.value or opt.label or "") for opt in (self.options or []) ]

        uid = meta_unique_id(self.meta)
        if uid:
            await ds_save_message_state(
                uid,
                channel_id=self.origin_channel_id,
                message_id=self.origin_message_id,
                view="cancel_only",
                options=opt_strings,   # <— jetzt Strings
                meta=self.meta
            )

# ====== VIEW: SELECTION (ephemeral) ======
class SelectionView(discord.ui.View):
    def __init__(self, options: list[str], context_label: str, origin_message_id: int, origin_channel_id: int, meta: dict | None, timeout: float = 120):
        super().__init__(timeout=timeout)
        self.add_item(DynamicSelect(options, context_label, origin_message_id, origin_channel_id, meta))

# ====== MODAL: DECLINE/CANCEL ======
class DeclineReasonModal(discord.ui.Modal):
    def __init__(self, kind: str, origin_message_id: int, origin_channel_id: int, meta: dict | None):
        title = "Decline – Enter Reason" if kind == "decline" else "Cancel – Enter Reason"
        super().__init__(title=title)
        self.kind = kind
        self.origin_message_id = origin_message_id
        self.origin_channel_id = origin_channel_id
        self.meta = meta

        self.reason_input = discord.ui.TextInput(
            label="Reason",
            style=discord.TextStyle.paragraph,
            placeholder="Please enter the reason...",
            required=True,
            max_length=500
        )
        self.add_item(self.reason_input)

    async def on_submit(self, interaction: discord.Interaction):
        if not user_allowed(interaction.user):
            await interaction.response.send_message("You don't have permission to interact with this item. ❌", ephemeral=True)
            return

        reason = self.reason_input.value.strip()

        payload = {
            "type": self.kind,  # "decline" | "cancel"
            "reason": reason,
            "discord": {
                "user_id": str(interaction.user.id),
                "username": interaction.user.name,
                "guild_id": str(interaction.guild.id) if interaction.guild else None,
                "channel_id": str(self.origin_channel_id),
                "message_id": str(self.origin_message_id),
            },
            "meta": self.meta, 
        }
        ok, info = await publish_to_roblox(payload)
        if not ok:
            print("[Roblox publish] failed:", info)
            
        if self.meta and self.meta.get("uniqueId"):
            if self.kind == "decline":
                await ds_update_status(
                    self.meta["uniqueId"],
                    status="declined",
                    approved=False,
                    declined=True,
                    decline_reason=reason,
                    patch={
                        "declinedByDiscordUser": str(interaction.user.id),
                    },
                )
            else:  # cancel
                await ds_update_status(
                    self.meta["uniqueId"],
                    status="canceled",
                    approved=False,
                    declined=False,
                    canceled=True,
                    decline_reason=reason,
                    patch={
                        "canceledByDiscordUser": str(interaction.user.id),
                    },
                )

        await interaction.response.send_message("Thank you, the reason was submitted to the user. ✅", ephemeral=True)
        try:
            chan = interaction.client.get_channel(self.origin_channel_id) or await interaction.client.fetch_channel(self.origin_channel_id)
            msg = await chan.fetch_message(self.origin_message_id)
            await msg.edit(view=None)
            uid = meta_unique_id(self.meta)
            if uid:
                await ds_save_message_state(
                    uid,
                    channel_id=self.origin_channel_id,
                    message_id=self.origin_message_id,
                    view="final",
                    options=[],
                    meta=self.meta
                )
        except Exception as e:
            print("[Edit to remove all buttons] failed:", e)

# ====== ACCEPT / DECLINE VIEW ======
class AcceptDeclineView(discord.ui.View):
    def __init__(self, options: list[str], meta: dict | None = None, timeout: float | None = None):
        super().__init__(timeout=timeout)  # => None = persistent
        self.options = options
        self.meta = meta
        self.origin_message_id: Optional[int] = None
        self.origin_channel_id: Optional[int] = None

    def attach_origin(self, message: discord.Message):
        self.origin_message_id = message.id
        self.origin_channel_id = message.channel.id

    @discord.ui.button(label="Accept", style=discord.ButtonStyle.success, custom_id="btn_accept")
    async def on_accept(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not user_allowed(interaction.user):
            await interaction.response.send_message("You don't have permission to interact with this item. ❌", ephemeral=True)
            return
        await interaction.response.send_message(
            content="You selected **Accept**. Now pick one of the location:",
            view=SelectionView(self.options, context_label="accept",
                               origin_message_id=self.origin_message_id,
                               origin_channel_id=self.origin_channel_id,
                               meta=self.meta),
            ephemeral=True
        )

    @discord.ui.button(label="Decline", style=discord.ButtonStyle.danger, custom_id="btn_decline")
    async def on_decline(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not user_allowed(interaction.user):
            await interaction.response.send_message("You don't have permission to interact with this item. ❌", ephemeral=True)
            return
        await interaction.response.send_modal(
            DeclineReasonModal(kind="decline",
                               origin_message_id=self.origin_message_id,
                               origin_channel_id=self.origin_channel_id,
                               meta=self.meta)
        )



def _parse_color(val):
    if val is None:
        return None
    if isinstance(val, int):
        return discord.Colour(val)
    if isinstance(val, str):
        s = val.strip()
        if s.startswith("#"):
            try:
                return discord.Colour(int(s[1:], 16))
            except:
                return None
        try:
            return discord.Colour(int(s, 10))
        except:
            return None
    return None

def build_embed_from_dict(d: dict) -> discord.Embed:
    e = discord.Embed(
        title=d.get("title"),
        description=d.get("description"),
        colour=_parse_color(d.get("color"))
    )
    for f in d.get("fields", []) or []:
        name = f.get("name"); value = f.get("value")
        if name and value:
            e.add_field(name=str(name), value=str(value), inline=bool(f.get("inline", False)))
    if d.get("url"):
        e.url = d["url"]
    if d.get("timestamp"):
        try:
            e.timestamp = discord.utils.parse_time(d["timestamp"])
        except Exception:
            pass
    foot = d.get("footer")
    if isinstance(foot, dict) and foot.get("text"):
        e.set_footer(text=str(foot["text"]))
    auth = d.get("author")
    if isinstance(auth, dict) and auth.get("name"):
        e.set_author(name=str(auth["name"]))
    if d.get("thumbnail"):
        e.set_thumbnail(url=str(d["thumbnail"]))
    if d.get("image"):
        e.set_image(url=str(d["image"]))
    return e

async def send_embed_with_actions_embed(
    channel: discord.abc.Messageable,
    embed_dict: dict,
    options: list[str],
    meta : dict | None
) -> discord.Message:
    embed = build_embed_from_dict(embed_dict)
    view = AcceptDeclineView(options, meta=meta, timeout=None)  # persistent
    # Notify a role about the new reservation and allow role mentions explicitly
    role_mention = "<@&1405914471590920298>"
    allowed = discord.AllowedMentions(roles=True)
    msg = await channel.send(content=role_mention, embed=embed, view=view, allowed_mentions=allowed)
    view.attach_origin(msg)

    # DS: message state speichern
    uid = meta_unique_id(meta)
    if uid:
        await ds_save_message_state(
            uid,
            channel_id=msg.channel.id,
            message_id=msg.id,
            view="accept_decline",
            options=options,
            meta=meta
        )

    # Nach Neustart wieder anklemmen (sicher ist sicher)
    channel._state._get_client().add_view(view, message_id=msg.id)

    return msg

async def send_embed_with_actions(
    channel: discord.abc.Messageable,
    title: str,
    description: str,
    options: list[str]
) -> discord.Message:
    """
    Postet ein Embed mit zwei Buttons (Accept/Decline).
    Klick auf Accept -> ephemeral Auswahl (Select), danach Publish an Roblox + Originalmsg -> CancelOnly.
    Klick auf Decline -> Modal (Grund), danach Publish an Roblox + Originalmsg -> CancelOnly.
    """
    embed = discord.Embed(title=title, description=description)
    view = AcceptDeclineView(options)
    msg = await channel.send(embed=embed, view=view)
    # Wichtig: Origin koppeln, damit wir später die Original-Nachricht editieren können
    view.attach_origin(msg)
    return msg


# ====== DEIN EXISTIERENDER BOT-KLEBER ======
_api_thread_started = False

@client.event
async def on_ready():
    global _api_thread_started
    print(f"We have logged in as {client.user}")

    # Bridge mit Bot + Funktions-Callback verbinden (für FastAPI)

    attach_embed(client, send_embed_with_actions_embed)

    # on_ready fires again on every Discord reconnect; a second uvicorn.run would
    # re-run the FastAPI startup hooks and swap the relay queues out from under the
    # live workers (every webhook relay then 504s). Start the API exactly once.
    if _api_thread_started:
        return
    _api_thread_started = True

    # FastAPI starten (Background-Thread)
    def run_api():
        port = int(os.getenv("PORT", "8001"))  # <— wichtig für Railway/Render
        uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
        print("FastAPI server started on http://0.0.0.0:",port)
    threading.Thread(target=run_api, daemon=True).start()
    

@client.event
async def setup_hook():
    ds = get_ds()
    if not ds:
        print("[PersistentViews] DS disabled -> skip restore")
        return

    try:
        index = await ds.get_full_index()
    except Exception as e:
        print("[PersistentViews] read index failed:", e)
        return

    restored = 0
    for uid, rec in (index or {}).items():
        if not isinstance(rec, dict):
            continue
        msg = rec.get("message") or {}
        view_type = (msg.get("view") or "").lower()
        channel_id = int(msg.get("channel_id") or 0)
        message_id = int(msg.get("message_id") or 0)
        meta = (msg.get("meta") or rec.get("meta") or {})  # falls du meta oben speicherst

        if not channel_id or not message_id:
            continue

        try:
            if view_type == "accept_decline":
                options = msg.get("options") or []
                v = AcceptDeclineView(options=options, meta=meta, timeout=None)
                v.origin_channel_id = channel_id
                v.origin_message_id = message_id
                client.add_view(v, message_id=message_id)
                restored += 1
            elif view_type == "cancel_only":
                v = CancelOnlyView(origin_message_id=message_id, origin_channel_id=channel_id, meta=meta, timeout=None)
                client.add_view(v, message_id=message_id)
                restored += 1
        except Exception as e:
            print(f"[PersistentViews] restore failed for {uid}: {e}")

    print(f"[PersistentViews] restored: {restored}")

@client.event
async def on_message(message: discord.Message):
    if message.author == client.user:
        return

    if message.content.startswith('$hello'):
        await message.channel.send('Hello!')

    # Demo-Trigger: schickt ein Embed mit Buttons + danach Select/Modal
    if message.content.startswith('$demo1'):
        choices = ["Option A", "Option B", "Option C"]
        await send_embed_with_actions(
            channel=message.channel,
            title="Roblox ↔ Discord Flow (Dev)",
            description=(
                "This is a demo message with **Accept**/**Decline** Buttons.\n"
                "After a click you will get an **ephemeral** Menu / a Modal.\n"
                "After finishing the message view will be set on **Cancel**"
            ),
            options=choices
        )

    if message.content.startswith("$demo"):
        await message.channel.send("Send a POST to `/from-roblox` – then your embed will appear here.")

@client.event
async def on_raw_reaction_add(payload):
    # aktuell nicht genutzt
    pass

# ====== START ======
client.run(BOT_TOKEN)
