from __future__ import annotations

import os
import hashlib
import mimetypes
import secrets
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

BASE = Path(__file__).resolve().parent
DATA = Path(os.environ.get("CHAT_DATA_DIR", str(BASE / "data"))).resolve()
UPLOADS = DATA / "uploads"
AVATARS = DATA / "avatars"
DB = DATA / "chat.db"
MAX_UPLOAD = 25 * 1024 * 1024
MAX_AVATAR = 5 * 1024 * 1024
for directory in (DATA, UPLOADS, AVATARS):
    directory.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="Chat Local", version="2.0")
connections: dict[WebSocket, dict[str, str]] = {}
LEGACY_USER = "legacy-user"
GENERAL_GROUP = "general"


def connect_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def initialize_db() -> None:
    """Create v2 tables and migrate the original messages table in place."""
    with connect_db() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("""CREATE TABLE IF NOT EXISTS users (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            token_hash TEXT NOT NULL,
            avatar_path TEXT,
            created_at TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS groups (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            avatar_path TEXT,
            owner_id TEXT NOT NULL,
            created_at TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS memberships (
            group_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            joined_at TEXT NOT NULL,
            PRIMARY KEY (group_id, user_id)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS group_bans (
            group_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            banned_at TEXT NOT NULL,
            PRIMARY KEY (group_id, user_id)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS messages (
            id TEXT PRIMARY KEY,
            username TEXT NOT NULL,
            kind TEXT NOT NULL,
            body TEXT,
            file_name TEXT,
            file_path TEXT,
            mime_type TEXT,
            created_at TEXT NOT NULL
        )""")
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(messages)")}
        for name, declaration in (
            ("user_id", "TEXT"),
            ("group_id", "TEXT"),
            ("edited_at", "TEXT"),
        ):
            if name not in columns:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {name} {declaration}")

        # Keep the old conversation: place prior messages in a General room.
        conn.execute("INSERT OR IGNORE INTO users VALUES (?, ?, ?, ?, ?)",
                     (LEGACY_USER, "Usuario anterior", token_hash(secrets.token_urlsafe(32)), None, now()))
        conn.execute("INSERT OR IGNORE INTO groups VALUES (?, ?, ?, ?, ?, ?)",
                     (GENERAL_GROUP, "General", "Sala creada al migrar el chat anterior.", None, LEGACY_USER, now()))
        conn.execute("INSERT OR IGNORE INTO memberships VALUES (?, ?, ?)", (GENERAL_GROUP, LEGACY_USER, now()))
        conn.execute("UPDATE messages SET user_id=? WHERE user_id IS NULL", (LEGACY_USER,))
        conn.execute("UPDATE messages SET group_id=? WHERE group_id IS NULL", (GENERAL_GROUP,))


def find_user(user_id: str, token: str, conn: sqlite3.Connection | None = None) -> sqlite3.Row | None:
    own = conn is None
    if own:
        conn = connect_db()
    try:
        row = conn.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
        if row and secrets.compare_digest(row["token_hash"], token_hash(token)):
            return row
        return None
    finally:
        if own and conn:
            conn.close()


def require_user(user_id: str, token: str, conn: sqlite3.Connection | None = None) -> sqlite3.Row:
    user = find_user(user_id, token, conn)
    if not user:
        raise HTTPException(401, "Perfil o sesión no válido. Vuelve a crear tu perfil.")
    return user


def require_membership(user_id: str, group_id: str, conn: sqlite3.Connection) -> None:
    if not conn.execute("SELECT 1 FROM memberships WHERE user_id=? AND group_id=?", (user_id, group_id)).fetchone():
        raise HTTPException(403, "Primero debes unirte a este grupo.")


def avatar_url(kind: str, item_id: str, path: str | None) -> str | None:
    return f"/avatars/{kind}/{item_id}" if path else None


def message_payload(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"], "user_id": row["user_id"], "group_id": row["group_id"],
        "username": row["username"], "avatar_url": avatar_url("users", row["user_id"], row["user_avatar"]),
        "kind": row["kind"], "body": row["body"], "file_name": row["file_name"],
        "mime_type": row["mime_type"], "file_url": f"/files/{row['id']}" if row["file_name"] else None,
        "created_at": row["created_at"], "edited_at": row["edited_at"],
    }


def get_group_row(conn: sqlite3.Connection, group_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM groups WHERE id=?", (group_id,)).fetchone()


async def send_room(group_id: str, payload: dict) -> None:
    stale = []
    for ws, info in list(connections.items()):
        if info["group_id"] == group_id:
            try:
                await ws.send_json(payload)
            except Exception:
                stale.append(ws)
    for ws in stale:
        connections.pop(ws, None)


async def send_user(user_id: str, payload: dict) -> None:
    stale = []
    for ws, info in list(connections.items()):
        if info["user_id"] == user_id:
            try:
                await ws.send_json(payload)
            except Exception:
                stale.append(ws)
    for ws in stale:
        connections.pop(ws, None)


async def publish_presence(group_id: str) -> None:
    online_ids = {info["user_id"] for info in connections.values() if info["group_id"] == group_id}
    with connect_db() as conn:
        rows = conn.execute("""SELECT u.id,u.name,u.avatar_path FROM memberships m
            JOIN users u ON u.id=m.user_id WHERE m.group_id=? ORDER BY u.name COLLATE NOCASE""", (group_id,)).fetchall()
    members = [{"id": row["id"], "name": row["name"],
                "avatar_url": avatar_url("users", row["id"], row["avatar_path"]),
                "online": row["id"] in online_ids} for row in rows]
    await send_room(group_id, {"type": "members", "members": members})
@app.on_event("startup")
def startup() -> None:
    initialize_db()


@app.get("/")
def home() -> FileResponse:
    return FileResponse(BASE / "index.html")


@app.post("/api/profile")
async def save_profile(
    name: str = Form(...), user_id: str | None = Form(None), token: str | None = Form(None),
    photo: UploadFile | None = File(None),
) -> dict:
    name = name.strip()[:40]
    if not name:
        raise HTTPException(400, "Escribe un nombre para tu perfil.")
    with connect_db() as conn:
        user = find_user(user_id or "", token or "", conn) if user_id and token else None
        new_profile = user is None
        if user_id and token and not user:
            raise HTTPException(401, "Sesión inválida.")
        if new_profile:
            user_id = uuid.uuid4().hex
            token = secrets.token_urlsafe(32)
            avatar_path = None
            conn.execute("INSERT INTO users VALUES (?, ?, ?, ?, ?)",
                         (user_id, name, token_hash(token), None, now()))
            conn.execute("INSERT OR IGNORE INTO memberships VALUES (?, ?, ?)", (GENERAL_GROUP, user_id, now()))
        else:
            avatar_path = user["avatar_path"]
            conn.execute("UPDATE users SET name=? WHERE id=?", (name, user_id))
        if photo and photo.filename:
            mime = (photo.content_type or "").lower()
            if not mime.startswith("image/") or mime == "image/svg+xml":
                raise HTTPException(415, "La foto debe ser una imagen PNG, JPEG, GIF o WebP.")
            content = await photo.read(MAX_AVATAR + 1)
            if not content or len(content) > MAX_AVATAR:
                raise HTTPException(413, "La foto de perfil no puede superar 5 MB.")
            suffix = Path(photo.filename).suffix.lower()[:8] or ".img"
            avatar_path = str(AVATARS / f"{user_id}{suffix}")
            Path(avatar_path).write_bytes(content)
            conn.execute("UPDATE users SET avatar_path=? WHERE id=?", (avatar_path, user_id))
        row = conn.execute("SELECT id,name,avatar_path FROM users WHERE id=?", (user_id,)).fetchone()
    result = {"user_id": user_id, "name": row["name"], "avatar_url": avatar_url("users", user_id, row["avatar_path"])}
    if new_profile:
        result["token"] = token
    await send_user(user_id, {"type": "profile", "profile": result})
    return result


@app.get("/api/profile")
def get_profile(user_id: str, token: str) -> dict:
    user = require_user(user_id, token)
    return {"user_id": user["id"], "name": user["name"],
            "avatar_url": avatar_url("users", user["id"], user["avatar_path"])}


@app.get("/api/groups")
def list_groups(user_id: str, token: str) -> list[dict]:
    require_user(user_id, token)
    with connect_db() as conn:
        rows = conn.execute("""SELECT g.*, COUNT(m.user_id) AS member_count,
            EXISTS(SELECT 1 FROM memberships mine WHERE mine.group_id=g.id AND mine.user_id=?) AS joined,
            EXISTS(SELECT 1 FROM group_bans b WHERE b.group_id=g.id AND b.user_id=?) AS banned
            FROM groups g LEFT JOIN memberships m ON m.group_id=g.id
            GROUP BY g.id ORDER BY g.name COLLATE NOCASE""", (user_id, user_id)).fetchall()
    return [{"id": r["id"], "name": r["name"], "description": r["description"],
             "avatar_url": avatar_url("groups", r["id"], r["avatar_path"]),
             "member_count": r["member_count"], "joined": bool(r["joined"]), "banned": bool(r["banned"]), "owner_id": r["owner_id"]} for r in rows]


@app.post("/api/groups")
def create_group(name: str = Form(...), description: str = Form(""), user_id: str = Form(...), token: str = Form(...)) -> dict:
    name = name.strip()[:50]
    if not name:
        raise HTTPException(400, "El grupo necesita un nombre.")
    with connect_db() as conn:
        require_user(user_id, token, conn)
        group_id = uuid.uuid4().hex
        conn.execute("INSERT INTO groups VALUES (?, ?, ?, ?, ?, ?)",
                     (group_id, name, description.strip()[:500], None, user_id, now()))
        conn.execute("INSERT INTO memberships VALUES (?, ?, ?)", (group_id, user_id, now()))
        row = get_group_row(conn, group_id)
    return {"id": row["id"], "name": row["name"], "description": row["description"],
            "avatar_url": None, "member_count": 1, "joined": True, "owner_id": user_id}


@app.post("/api/groups/{group_id}/join")
def join_group(group_id: str, user_id: str = Form(...), token: str = Form(...)) -> dict:
    with connect_db() as conn:
        require_user(user_id, token, conn)
        group = get_group_row(conn, group_id)
        if not group:
            raise HTTPException(404, "No se encontró el grupo.")
        if conn.execute("SELECT 1 FROM group_bans WHERE group_id=? AND user_id=?", (group_id, user_id)).fetchone():
            raise HTTPException(403, "El creador te expulsó de este grupo.")
        conn.execute("INSERT OR IGNORE INTO memberships VALUES (?, ?, ?)", (group_id, user_id, now()))
        count = conn.execute("SELECT COUNT(*) FROM memberships WHERE group_id=?", (group_id,)).fetchone()[0]
    return {"id": group["id"], "name": group["name"], "description": group["description"],
            "avatar_url": avatar_url("groups", group_id, group["avatar_path"]),
            "member_count": count, "joined": True, "owner_id": group["owner_id"]}


@app.post("/api/groups/{group_id}/members/{member_id}/kick")
async def kick_member(group_id: str, member_id: str, user_id: str = Form(...), token: str = Form(...)) -> dict:
    with connect_db() as conn:
        require_user(user_id, token, conn)
        group = get_group_row(conn, group_id)
        if not group:
            raise HTTPException(404, "No se encontró el grupo.")
        if group["owner_id"] != user_id:
            raise HTTPException(403, "Solo el creador del grupo puede expulsar integrantes.")
        if member_id == group["owner_id"]:
            raise HTTPException(400, "El creador no puede expulsarse a sí mismo.")
        cursor = conn.execute("DELETE FROM memberships WHERE group_id=? AND user_id=?", (group_id, member_id))
        if not cursor.rowcount:
            raise HTTPException(404, "Esa persona no pertenece al grupo.")
        conn.execute("INSERT OR REPLACE INTO group_bans VALUES (?, ?, ?)", (group_id, member_id, now()))
    for ws, info in list(connections.items()):
        if info["group_id"] == group_id and info["user_id"] == member_id:
            try:
                await ws.send_json({"type": "kicked", "group_id": group_id})
                await ws.close(code=4003, reason="Te retiraron de este grupo")
            except Exception:
                pass
            connections.pop(ws, None)
    await publish_presence(group_id)
    return {"ok": True, "member_id": member_id}


@app.post("/api/groups/{group_id}/delete")
async def delete_group(group_id: str, user_id: str = Form(...), token: str = Form(...)) -> dict:
    with connect_db() as conn:
        require_user(user_id, token, conn)
        group = get_group_row(conn, group_id)
        if not group:
            raise HTTPException(404, "No se encontró el grupo.")
        if group["owner_id"] != user_id:
            raise HTTPException(403, "Solo el creador original puede eliminar el grupo.")
        rows = conn.execute("SELECT file_path FROM messages WHERE group_id=? AND file_path IS NOT NULL", (group_id,)).fetchall()
        group_avatar = group["avatar_path"]
        conn.execute("DELETE FROM messages WHERE group_id=?", (group_id,))
        conn.execute("DELETE FROM memberships WHERE group_id=?", (group_id,))
        conn.execute("DELETE FROM group_bans WHERE group_id=?", (group_id,))
        conn.execute("DELETE FROM groups WHERE id=?", (group_id,))
    for row in rows:
        path = Path(row["file_path"]).resolve()
        if path.is_relative_to(UPLOADS.resolve()):
            path.unlink(missing_ok=True)
    if group_avatar:
        path = Path(group_avatar).resolve()
        if path.is_relative_to(AVATARS.resolve()):
            path.unlink(missing_ok=True)
    await send_room(group_id, {"type": "group_deleted", "group_id": group_id})
    for ws, info in list(connections.items()):
        if info["group_id"] == group_id:
            try:
                await ws.close(code=4004, reason="El grupo fue eliminado")
            except Exception:
                pass
            connections.pop(ws, None)
    return {"ok": True, "group_id": group_id}

@app.post("/api/groups/{group_id}/settings")
async def update_group(
    group_id: str, user_id: str = Form(...), token: str = Form(...),
    name: str = Form(...), description: str = Form(""), photo: UploadFile | None = File(None),
) -> dict:
    name = name.strip()[:50]
    if not name:
        raise HTTPException(400, "El grupo necesita un nombre.")
    with connect_db() as conn:
        require_user(user_id, token, conn)
        group = get_group_row(conn, group_id)
        if not group:
            raise HTTPException(404, "No se encontró el grupo.")
        if group["owner_id"] != user_id:
            raise HTTPException(403, "Solo quien creó el grupo puede editar sus datos.")
        path = group["avatar_path"]
        if photo and photo.filename:
            mime = (photo.content_type or "").lower()
            if not mime.startswith("image/") or mime == "image/svg+xml":
                raise HTTPException(415, "El logo debe ser una imagen PNG, JPEG, GIF o WebP.")
            content = await photo.read(MAX_AVATAR + 1)
            if not content or len(content) > MAX_AVATAR:
                raise HTTPException(413, "La imagen del grupo no puede superar 5 MB.")
            path = str(AVATARS / f"group-{group_id}{Path(photo.filename).suffix.lower()[:8] or '.img'}")
            Path(path).write_bytes(content)
        conn.execute("UPDATE groups SET name=?,description=?,avatar_path=? WHERE id=?",
                     (name, description.strip()[:500], path, group_id))
        result = {"id": group_id, "name": name, "description": description.strip()[:500],
                  "avatar_url": avatar_url("groups", group_id, path), "owner_id": user_id}
    await send_room(group_id, {"type": "group", "group": result})
    return result


@app.get("/api/messages")
def history(group_id: str, user_id: str, token: str) -> list[dict]:
    with connect_db() as conn:
        require_user(user_id, token, conn)
        require_membership(user_id, group_id, conn)
        rows = conn.execute("""SELECT m.*, u.avatar_path AS user_avatar FROM messages m
            LEFT JOIN users u ON u.id=m.user_id WHERE m.group_id=? ORDER BY m.created_at,m.id""", (group_id,)).fetchall()
    return [message_payload(row) for row in rows]


@app.post("/api/upload")
async def upload_file(
    user_id: str = Form(...), token: str = Form(...), group_id: str = Form(...),
    file: UploadFile = File(...),
) -> dict:
    name = (file.filename or "archivo").replace("\\", "/").split("/")[-1][:180]
    mime = (file.content_type or mimetypes.guess_type(name)[0] or "application/octet-stream").lower()
    content = await file.read(MAX_UPLOAD + 1)
    if not content or len(content) > MAX_UPLOAD:
        raise HTTPException(413, "El archivo debe pesar entre 1 byte y 25 MB.")
    kind = "file"
    if mime.startswith("image/") and mime != "image/svg+xml": kind = "image"
    elif mime.startswith("audio/"): kind = "audio"
    elif mime.startswith("video/"): kind = "video"
    with connect_db() as conn:
        user = require_user(user_id, token, conn)
        require_membership(user_id, group_id, conn)
        message_id = uuid.uuid4().hex
        path = UPLOADS / f"{message_id}{Path(name).suffix[:12]}"
        path.write_bytes(content)
        created = now()
        conn.execute("INSERT INTO messages (id,username,kind,body,file_name,file_path,mime_type,created_at,user_id,group_id,edited_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                     (message_id, user["name"], kind, None, name, str(path), mime, created, user_id, group_id, None))
        row = conn.execute("SELECT m.*,u.avatar_path AS user_avatar FROM messages m LEFT JOIN users u ON u.id=m.user_id WHERE m.id=?", (message_id,)).fetchone()
    payload = message_payload(row)
    await send_room(group_id, {"type": "message", "message": payload})
    return payload


@app.get("/files/{message_id}")
def get_file(message_id: str, user_id: str, token: str) -> FileResponse:
    with connect_db() as conn:
        require_user(user_id, token, conn)
        row = conn.execute("SELECT file_path,file_name,mime_type,group_id FROM messages WHERE id=?", (message_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Archivo no encontrado.")
        require_membership(user_id, row["group_id"], conn)
    path = Path(row["file_path"]).resolve()
    if not path.is_relative_to(UPLOADS.resolve()) or not path.is_file():
        raise HTTPException(404, "Archivo no encontrado.")
    disposition = "inline" if row["mime_type"].startswith(("image/", "audio/", "video/")) and row["mime_type"] != "image/svg+xml" else "attachment"
    return FileResponse(path, media_type=row["mime_type"], filename=row["file_name"], content_disposition_type=disposition,
                        headers={"X-Content-Type-Options": "nosniff"})


@app.get("/avatars/{kind}/{item_id}")
def get_avatar(kind: str, item_id: str) -> FileResponse:
    if kind == "users": table, key = "users", "id"
    elif kind == "groups": table, key = "groups", "id"
    else: raise HTTPException(404, "Imagen no encontrada.")
    with connect_db() as conn:
        row = conn.execute(f"SELECT avatar_path FROM {table} WHERE {key}=?", (item_id,)).fetchone()
    if not row or not row["avatar_path"]: raise HTTPException(404, "Imagen no encontrada.")
    path = Path(row["avatar_path"]).resolve()
    if not path.is_relative_to(AVATARS.resolve()) or not path.is_file(): raise HTTPException(404, "Imagen no encontrada.")
    return FileResponse(path, headers={"X-Content-Type-Options": "nosniff"})


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    group_id = ""
    try:
        credentials = await ws.receive_json()
        if credentials.get("type") != "auth":
            await ws.close(code=1008, reason="Se requiere autenticación")
            return
        user_id = str(credentials.get("user_id", ""))
        token = str(credentials.get("token", ""))
        group_id = str(credentials.get("group_id", ""))
        with connect_db() as conn:
            user = find_user(user_id, token, conn)
            is_member = conn.execute("SELECT 1 FROM memberships WHERE user_id=? AND group_id=?", (user_id, group_id)).fetchone()
        if not user or not is_member:
            await ws.close(code=1008, reason="Perfil o grupo no válido")
            return
        connections[ws] = {"user_id": user_id, "group_id": group_id}
        await publish_presence(group_id)
        await ws.send_json({"type": "ready"})
        while True:
            data = await ws.receive_json()
            kind = data.get("type")
            if kind == "message":
                body = str(data.get("body", "")).strip()[:4000]
                if not body: continue
                message_id, created = uuid.uuid4().hex, now()
                with connect_db() as conn:
                    conn.execute("INSERT INTO messages (id,username,kind,body,file_name,file_path,mime_type,created_at,user_id,group_id,edited_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                                 (message_id, user["name"], "text", body, None, None, None, created, user_id, group_id, None))
                    row = conn.execute("SELECT m.*,u.avatar_path AS user_avatar FROM messages m LEFT JOIN users u ON u.id=m.user_id WHERE m.id=?", (message_id,)).fetchone()
                await send_room(group_id, {"type": "message", "message": message_payload(row)})
            elif kind == "edit":
                message_id = str(data.get("id", ""))
                body = str(data.get("body", "")).strip()[:4000]
                if not body: continue
                with connect_db() as conn:
                    row = conn.execute("SELECT user_id,group_id,kind FROM messages WHERE id=?", (message_id,)).fetchone()
                    if not row or row["group_id"] != group_id or row["user_id"] != user_id or row["kind"] != "text":
                        await ws.send_json({"type": "error", "message": "Solo puedes editar tus propios mensajes de texto."})
                        continue
                    edited = now()
                    conn.execute("UPDATE messages SET body=?,edited_at=? WHERE id=?", (body, edited, message_id))
                await send_room(group_id, {"type": "edited", "id": message_id, "body": body, "edited_at": edited})
            elif kind == "delete":
                message_id = str(data.get("id", ""))
                with connect_db() as conn:
                    row = conn.execute("SELECT user_id,group_id,file_path FROM messages WHERE id=?", (message_id,)).fetchone()
                    if not row or row["group_id"] != group_id or row["user_id"] != user_id:
                        await ws.send_json({"type": "error", "message": "Solo puedes eliminar tus propios mensajes."})
                        continue
                    conn.execute("DELETE FROM messages WHERE id=?", (message_id,))
                if row["file_path"]:
                    path = Path(row["file_path"]).resolve()
                    if path.is_relative_to(UPLOADS.resolve()): path.unlink(missing_ok=True)
                await send_room(group_id, {"type": "deleted", "id": message_id})
    except WebSocketDisconnect:
        connections.pop(ws, None)
        await publish_presence(group_id)
    except Exception:
        connections.pop(ws, None)
        await publish_presence(group_id)
        raise
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8001")),
    )




