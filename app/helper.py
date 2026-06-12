# app/roblox_datastore.py
from __future__ import annotations
import os
import json
from typing import Any, Dict, List, Optional, Tuple
import asyncio

import httpx

INDEX_KEY = "INDEX_V1"

# ==== Key-Design (konstant & lesbar) ====
def reservation_key(unique_id: str) -> str:
    return f"reservations:{unique_id}"

def owner_index_key(owner_id: int | str, unique_id: str) -> str:
    return f"ownerIndex:{owner_id}:{unique_id}"


class RobloxDataStoreClient:
    """
    Thin Client für Roblox Open Cloud DataStore API.
    - Unterstützt ETag/If-Match für atomische Updates
    - Kapselt Standard-Endpoints (get/set/delete, list keys)
    - Bringt Convenience-Methoden für dein Reservations-Design mit
    """
    def __init__(
        self,
        api_key: str,
        universe_id: str | int,
        datastore_name: str,
        scope: str = "global",
        timeout: float = 10.0,
    ):
        self.api_key = api_key
        self.universe_id = str(universe_id)
        self.datastore_name = datastore_name
        self.scope = scope
        self._base = f"https://apis.roblox.com/datastores/v1/universes/{self.universe_id}/standard-datastores"
        self._timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    async def _merge_index(self, mutator) -> str:
        """
        Lädt INDEX_V1 (oder leeres {}), ruft mutator(dict) auf,
        schreibt atomisch mit ETag zurück. Bei ETag-Konflikt 3x retry.
        Rückgabe: neues ETag.
        """
        retries = 3
        current, etag = await self.get_entry(INDEX_KEY)
        if current is None:
            current, etag = {}, None

        for _ in range(retries):
            new_map = await mutator(dict(current)) if asyncio.iscoroutinefunction(mutator) else mutator(dict(current))
            try:
                return await self.set_entry(INDEX_KEY, new_map, etag=etag)
            except httpx.HTTPStatusError as e:
                # 412 Precondition Failed -> ETag Mismatch
                if e.response.status_code == 412:
                    current, etag = await self.get_entry(INDEX_KEY)
                    if current is None:
                        current, etag = {}, None
                    continue
                raise
        # letzter Versuch ohne weitere Re-Reads
        new_map = await mutator(dict(current)) if asyncio.iscoroutinefunction(mutator) else mutator(dict(current))
        return await self.set_entry(INDEX_KEY, new_map, etag=etag)

    async def _ac(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout)
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
    async def get_full_index(self) -> Dict[str, Any]:
        data, _ = await self.get_entry(INDEX_KEY)
        return data or {}

    async def upsert_in_index(self, entry: Dict[str, Any]) -> str:
        uid = str(entry.get("uniqueId") or entry.get("unique_id"))
        if not uid:
            raise ValueError("entry.uniqueId fehlt")
        def mut(m):
            m[uid] = entry
            return m
        return await self._merge_index(mut)

    async def patch_in_index(self, unique_id: str, patch: Dict[str, Any]) -> str:
        def mut(m):
            base = m.get(unique_id, {})
            base.update(patch)
            m[unique_id] = base
            return m
        return await self._merge_index(mut)

    async def remove_from_index(self, unique_id: str) -> str:
        def mut(m):
            m.pop(unique_id, None)
            return m
        return await self._merge_index(mut)

    # -------- Low-level primitives --------

    async def get_entry(self, key: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """
        GET Entry → (value, etag). Gibt (None, None) zurück, wenn 404 (nicht vorhanden).
        """
        ac = await self._ac()
        url = f"{self._base}/datastore/entries/entry"
        params = {"datastoreName": self.datastore_name, "scope": self.scope, "entryKey": key}
        r = await ac.get(url, params=params, headers={"x-api-key": self.api_key})
        if r.status_code == 404:
            return None, None
        r.raise_for_status()
        etag = r.headers.get("etag")
        # Body ist exakt der gespeicherte JSON-Wert
        data = r.json()
        return data, etag

    async def set_entry(
        self,
        key: str,
        value: Dict[str, Any],
        *,
        etag: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None,
        user_ids: Optional[List[int]] = None,
    ) -> str:
        """
        PUT Entry. Bei etag=... wird If-Match gesetzt (optimistische Concurrency).
        Rückgabe: neues ETag.
        """
        ac = await self._ac()
        url = f"{self._base}/datastore/entries/entry"
        params = {"datastoreName": self.datastore_name, "scope": self.scope, "entryKey": key}
        headers = {
            "x-api-key": self.api_key,
            "Content-Type": "application/json",
        }
        if etag:
            headers["If-Match"] = etag
        if attributes is not None:
            headers["roblox-entry-attributes"] = json.dumps(attributes, separators=(",", ":"))
        if user_ids is not None:
            headers["roblox-entry-userids"] = json.dumps(user_ids, separators=(",", ":"))

        r = await ac.post(url, params=params, headers=headers, content=json.dumps(value, separators=(",", ":")))
        # Hinweis: Open Cloud nutzt POST für Set; einige Docs nennen PUT—dieser Endpoint erwartet POST.
        r.raise_for_status()
        new_etag = r.headers.get("etag")
        return new_etag or ""

    async def delete_entry(self, key: str) -> None:
        ac = await self._ac()
        url = f"{self._base}/datastore/entries/entry"
        params = {"datastoreName": self.datastore_name, "scope": self.scope, "entryKey": key}
        r = await ac.delete(url, params=params, headers={"x-api-key": self.api_key})
        if r.status_code in (200, 204, 404):
            return
        r.raise_for_status()

    async def list_keys(
        self, *, prefix: Optional[str] = None, limit: int = 100, cursor: Optional[str] = None
    ) -> Tuple[List[str], Optional[str]]:
        """
        Listet Keys (nur Namen) mit optionalem Prefix. Gibt (keys, next_cursor) zurück.
        """
        ac = await self._ac()
        url = f"{self._base}/datastore/entries"
        params = {"datastoreName": self.datastore_name, "scope": self.scope, "limit": str(limit)}
        if prefix:
            params["prefix"] = prefix
        if cursor:
            params["cursor"] = cursor
        r = await ac.get(url, params=params, headers={"x-api-key": self.api_key})
        r.raise_for_status()
        js = r.json()
        keys = [item["key"] for item in js.get("keys", [])]
        return keys, js.get("nextPageCursor")

    # -------- Reservations: convenience --------

    async def put_reservation_pending(
        self,
        unique_id: str,
        owner_id: int,
        questions: Dict[str, Any],
        *,
        extra: Optional[Dict[str, Any]] = None,
        created_at: Optional[int] = None,
    ) -> str:
        """
        Erstellt/überschreibt eine Reservation auf 'pending' + legt einen Owner-Index-Key an.
        """
        from time import time
        payload: Dict[str, Any] = {
            "uniqueId": unique_id,
            "ownerID": owner_id,
            "status": "pending",
            "approved": False,
            "declined": False,
            "questions": {
                **questions,
                "uniqueId": unique_id,
            },
            "createdAt": created_at or int(time()),
            "updatedAt": created_at or int(time()),
        }
        if extra:
            payload.update(extra)

        key = reservation_key(unique_id)
        etag = await self.set_entry(key, payload)
        # Owner-Index: Value egal (klein halten)
        await self.upsert_in_index(payload)   # <-- Aggregat-Key aktualisieren
        return etag

    async def update_reservation_status(
        self,
        unique_id: str,
        *,
        status: str,
        approved: Optional[bool] = None,
        declined: Optional[bool] = None,
        decline_reason: Optional[str] = None,
        canceled: Optional[bool] = None,
        patch: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        Read-Modify-Write mit ETag: aktualisiert status/flags/declineReason + optionalen Patch.
        Gibt neues ETag zurück.
        """
        from time import time
        key = reservation_key(unique_id)
        current, etag = await self.get_entry(key)
        if current is None:
            # Wenn du willst: automatisch anlegen? Hier bewusst 404-Fehler werfen.
            raise KeyError(f"Reservation {unique_id} not found")

        # Patchen:
        current["status"] = status
        if approved is not None:
            current["approved"] = bool(approved)
        if declined is not None:
            current["declined"] = bool(declined)
        if canceled is not None:
            current["canceled"] = bool(canceled)
        if decline_reason is not None:
            current["declineReason"] = decline_reason
        current["updatedAt"] = int(time())

        if patch:
            # Flaches Merge (bewusst simpel, damit deterministisch)
            for k, v in patch.items():
                current[k] = v

        # Atomisch zurückschreiben:
        new_etag = await self.set_entry(key, current, etag=etag)
        # Aggregat-Key patchen (gleiche Felder)
        await self.patch_in_index(unique_id, current)
        return new_etag

    async def list_reservations_for_owner(
        self, owner_id: int, *, max_items: int = 50
    ) -> List[Dict[str, Any]]:
        """
        Alle Reservations für einen Owner auflisten (über Index-Keys), dann die Einträge holen.
        Achtung: ruft pro Treffer einen GET – bitte max_items sinnvoll setzen.
        """
        results: List[Dict[str, Any]] = []
        prefix = f"ownerIndex:{owner_id}:"
        cursor: Optional[str] = None

        while len(results) < max_items:
            keys, cursor = await self.list_keys(prefix=prefix, limit=min(100, max_items - len(results)), cursor=cursor)
            if not keys:
                break
            # uniqueId aus Key extrahieren
            for k in keys:
                # k = ownerIndex:<ownerId>:<uniqueId>
                parts = k.split(":")
                if len(parts) >= 3:
                    unique_id = parts[-1]
                    data, _ = await self.get_entry(reservation_key(unique_id))
                    if data is not None:
                        results.append(data)
            if not cursor:
                break

        return results


# ==== Bequemer Factory (liest .env) ====
def client_from_env() -> RobloxDataStoreClient:
    api_key = os.getenv("ROBLOX_API_KEY")
    universe_id = os.getenv("ROBLOX_UNIVERSE_ID")
    datastore_name = os.getenv("RC_DATASTORE_NAME", "Reservations")
    scope = os.getenv("RC_SCOPE", "global")
    if not api_key or not universe_id:
        raise RuntimeError("RC_API_KEY/ROBLOX_API_KEY und RC_UNIVERSE_ID/ROBLOX_UNIVERSE_ID müssen gesetzt sein")
    return RobloxDataStoreClient(api_key=api_key, universe_id=universe_id, datastore_name=datastore_name, scope=scope)
