# Re-export the shared AESCipher from core_lib so callers can keep using
# `from authentication.aes_cipher import AESCipher` unchanged.
#
# core_lib's AESCipher reads AES_KEY / AES_IV from the environment (this service
# already sets them in .env), and both encrypt() and decrypt() are SYNCHRONOUS.
# The old local cipher marked encrypt() as async; the one `await cipher.encrypt`
# call site has been updated to drop the await.
import os

from dotenv import load_dotenv

# Ensure AES_KEY / AES_IV are in os.environ before the cipher reads them.
load_dotenv()
# Fallback to the legacy platform key/IV when the deployed env doesn't set them
# (same values this service has always used). setdefault never overrides a real
# env var, so production secrets still take precedence.
os.environ.setdefault("AES_KEY", "4400132a0235d1a493f04f54b3d16e1c")
os.environ.setdefault("AES_IV", "e320e012c8d495b5")

from core_lib.crypto.aes_cipher import AESCipher

__all__ = ["AESCipher"]
