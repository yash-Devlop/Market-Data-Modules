import uvicorn

from .api.app import app
from .core.config import load_config


def main() -> None:
    config = load_config()
    server = uvicorn.Server(
        uvicorn.Config(app, host=config.server.host, port=config.server.port)
    )
    app.state.server = server
    server.run()


if __name__ == "__main__":
    main()
