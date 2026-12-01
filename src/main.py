import logging

from nicegui import app, ui

from broker.registry import BrokerConnection, BrokerRegistry
from broker.ssi.auth_service import SSIAuthService
from config import config2,load_db_settings
from db.connection import Database
from interfaces.page1 import register_auth_page
from interfaces.page2 import register_db_page

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

registry = BrokerRegistry()
registry.register(
    BrokerConnection(
        connection_id="ssi-trading",
        broker="SSI",
        label="SSI - trading/streaming (OTP)",
        service=SSIAuthService(config2),
    )
)
# Add further brokers with one more registry.register(...) call. Give every extra SSI
# connection its own cache file: SSIAuthService(cfg, token_path=token_path_for("ssi-data")).

app.on_startup(registry.start_all)
app.on_shutdown(registry.close_all)
register_auth_page(registry)

db = Database(load_db_settings())
app.on_startup(db.start)
app.on_shutdown(db.close)
register_db_page(db)

if __name__ in {"__main__", "__mp_main__"}:
    # Bind to localhost only: this page can authenticate against a broker account.
    ui.run(host="127.0.0.1", port=8080, title="Broker Connections", reload=False, show=False)
