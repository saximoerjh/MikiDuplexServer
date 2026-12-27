import os

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "miki_duplex.api.app:create_app",
        factory=True,
        host=os.getenv("MIKI_API_HOST", "127.0.0.1"),
        port=int(os.getenv("MIKI_API_PORT", "8891")),
        workers=1,
        access_log=False,
    )
