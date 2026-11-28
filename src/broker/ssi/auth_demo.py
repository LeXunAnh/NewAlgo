from ssi_sdk import Auth, Config, Data,AsyncAuth, AsyncTrading, Trading,AsyncData,AsyncStream
from src.config import config2
from src.broker.ssi.auth_helper import save_token,load_token
import asyncio
from ssi_sdk.exceptions import AuthenticationError, SSIError

""" 
    Usecase1 : 4 -> 5 -> 2 -> 678 -> 0
    Usecase2 : 9 -> 5 -> 678 -> 0
    Usecase3 : 9 -> 3 -> 2 -> 5 -> 678 -> 0
    Usecase4 : 
    Usecase5 : 
"""

def print_menu() -> None:
    print("\n===== SSI AUTH CLI =====")
    print("1. Yêu cầu gửi OTP (request_otp)")
    print("2. Cache token")
    print("3. Làm mới token (refresh)")
    print("4. Tự động xác thực (ensure_authenticated)")
    print("5. Xem trạng thái token hiện tại")
    print("6. Demo kết nối")
    print("7. Demo kết nối data")
    print("8. Demo kết nối streaming")
    print("9. Kiểm tra cache token và Kết nối")
    print("0. Thoát")
    print("=========================")

def mask_secret(value: str | None) -> str:
    """Che giá trị nhạy cảm, chỉ giữ vài ký tự đầu/cuối để nhận diện."""
    if not value:
        return "None"
    if len(value) <= 12:
        return "***"
    return f"{value[:6]}...{value[-4:]}"
 
def print_token(token) -> None:
    if token is None:
        print("Chưa có token.")
        return
    print(f"Access token : {mask_secret(token.access_token)}")
    print(f"Expires at   : {token.expires_at}")
 
 
async def main() -> None:
    current_token = None
 
    async with AsyncAuth(config2) as auth:
        while True:
            print_menu()
            choice = input("Chọn chức năng: ").strip()
 
            try:
                if choice == "1":
                    result = await auth.request_otp()
                    print("Đã yêu cầu gửi OTP.")
                    print(result)
 
                elif choice == "2":
                    save_token(auth.token)

                elif choice == "3":
                    current_token = await auth.refresh()
                    print("Đã làm mới token.")
                    print_token(current_token)
 
                elif choice == "4":
                    otp = input(
                        "Nhập mã OTP (bỏ trống nếu không cần): "
                    ).strip() 
                    current_token = await auth.ensure_authenticated(
                        otp=otp if otp else None
                    )
                    print("Đã đảm bảo phiên xác thực hợp lệ.")
 
                elif choice == "5":
                    print_token(auth.token)
                    print(f"Is_token_expired : {auth.is_token_expired}")
                    print(f"Has_refresh_token: {auth.has_refresh_token}")

                elif choice == "6":
                    async with AsyncTrading(auth) as trading:
                      accounts = await trading.account.get_account_info()
                      print(accounts)

                elif choice == "7":
                    async with AsyncData(auth) as data:
                      info = await data.market_data.get_securities_info("SSI")
                      print(info)

                elif choice == "8":
                    async with AsyncStream(auth) as stream:
                      await stream.streaming.connect()
                      stream.streaming.on_data = lambda msg: print(msg)
                      await stream.streaming.subscribe_symbol_trade(["SSI"])
                      await stream.streaming.wait()

                elif choice == "9":
                    cached_token = load_token()
                    if cached_token is not None:
                      await auth.token_manager.set_token(cached_token)
                      if not auth.is_token_expired:
                        print("Token còn hạn, dùng token từ file.")
                        continue
                      print("Token đã hết hạn, chọn mục 3") 

                    print("Không tìm thấy token hợp lệ, thực hiện lại quy trình xác thực & OTP...")
                    
                    user_otp = input("Vui lòng nhập mã OTP 6 số: ").strip()
                    await auth.authenticate(otp=user_otp)

                    if auth.token:
                      save_token(auth.token)
                      print("Authenticate thành công, token đã lưu.")

                elif choice == "0":
                    print("Tạm biệt!")
                    exit(0)
 
                else:
                    print("Lựa chọn không hợp lệ, vui lòng thử lại.")
 
            except Exception as e:
                print(f"Lỗi: {e}")
 
 
if __name__ == "__main__":
    asyncio.run(main())
    