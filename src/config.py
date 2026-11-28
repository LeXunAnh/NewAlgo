"""
config.py — Tải cấu hình tự động từ .env 
========================================================================

"""
from ssi_sdk import Config
from dotenv import load_dotenv
import os

load_dotenv(".env")

""" Config no OTP for market data"""
config1 = Config(
    client_id=os.getenv("SSI_CLIENT_ID"),
    api_key=os.getenv("SSI_API_KEY"),
    api_secret=os.getenv("SSI_API_SECRET"),
    log_level="DEBUG",
    max_retries=3,
    retry_delay=1.0,
    rate_limit_per_second=5
)

""" Config must have OTP for streaming/trading data"""
config2 = Config(
    client_id=os.getenv("SSI_CLIENT_ID"),
    api_key=os.getenv("SSI_API_KEY"),
    api_secret=os.getenv("SSI_API_SECRET"),
    private_key=os.getenv("SSI_PRIVATE_KEY"),
    log_level="DEBUG",
    max_retries=3,
    retry_delay=1.0,
    rate_limit_per_second=5
)


