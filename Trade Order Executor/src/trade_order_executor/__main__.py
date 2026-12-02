import uvicorn

from .api.app import create_app
from .core.config import load_config


def main() -> None:
    config = load_config()
    uvicorn.run(create_app(config), host=config.server.host, port=config.server.port)


if __name__ == "__main__":
    main()
