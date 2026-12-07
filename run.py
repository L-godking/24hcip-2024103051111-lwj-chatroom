"""Project 1 startup entry point: python run.py"""
import os

from src.app import create_app

app = create_app()


if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    # Background archive/health/cleanup threads need a single process; disable the reloader to avoid duplicate thread starts
    app.run(host=host, port=port, debug=False, threaded=True, use_reloader=False)