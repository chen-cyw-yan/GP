"""生产环境加载：需支持 WebSocket，例如 eventlet + socketio。"""
from app import create_app
from app.extensions import socketio

app = create_app()
# gunicorn 示例（需 eventlet worker）:
# gunicorn --worker-class eventlet -w 1 'wsgi:app'
