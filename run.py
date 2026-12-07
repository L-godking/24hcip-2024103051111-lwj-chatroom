"""项目一启动入口：python run.py"""
import os

from src.app import create_app

app = create_app()


if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    # 后台归档/健康/清理线程需要单进程；关闭 reloader 防止线程重复启动
    app.run(host=host, port=port, debug=False, threaded=True, use_reloader=False)