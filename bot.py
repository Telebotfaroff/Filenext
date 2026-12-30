"""Root entry point for BotNext and other Python process hosts."""
import logging
import os

from filenext.bot.app import main

if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    main()
