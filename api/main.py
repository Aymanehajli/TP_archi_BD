"""BelReg API — FastAPI backend."""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.config import load_config
from api.routers import dirigeants, enterprises, search, statuts

cfg = load_config()

app = FastAPI(title="BelReg API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=cfg.get("api", {}).get("cors_origins", ["http://localhost:5173"]),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(search.router, prefix="/api")
app.include_router(enterprises.router, prefix="/api")
app.include_router(statuts.router, prefix="/api")
app.include_router(dirigeants.router, prefix="/api")


@app.get("/api/health")
def health():
    return {"status": "ok"}
