import asyncio
import logging
import uvicorn
from fastapi import FastAPI

logger = logging.getLogger(__name__)

class ApiServer:
    def __init__(self, application, host="127.0.0.1", port=8000):
        self.application = application
        self.host = host
        self.port = port
        self.app = FastAPI(title="Edge API", version="8.0.0")
        self.server = None
        self._register_routes()

    def _register_routes(self):
        self.app.get("/")(self.welcome)
        self.app.get("/status")(self.status)
        self.app.get("/config/{key:path}")(self.get_config)
        self.app.get("/config/all")(self.get_all_configs)
        self.app.put("/config/{key:path}")(self.set_config)

    async def welcome(self):
        return {"message": "Welcome to the Edge API Server!"}

    async def status(self):
        return self.application.status()

    async def get_config(self, key: str):
        return {"key": key, "value": self.application.config.get(key)}

    async def get_all_configs(self):
        return self.application.config.all()

    async def set_config(self, key: str, payload: dict):
        self.application.config.set(key, payload["value"])
        return {
            "key": key,
            "value": self.application.config.get(key),
            "message": "Configuration set successfully.",
        }

    async def start(self):
        config = uvicorn.Config(
            self.app,
            host=self.host,
            port=self.port,
            log_config=None,
        )
        self.server = uvicorn.Server(config)
        self.task = asyncio.create_task(self.server.serve())
        logger.info(f"API server started on {self.host}:{self.port}")

    async def stop(self):
        self.server.should_exit = True

    async def wait(self):
        await self.task
        
