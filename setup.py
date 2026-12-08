from setuptools import setup

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="tvdatafeed",
    version="1.3.0",
    packages=["tvDatafeed"],
    url="https://github.com/engsameranis-oss/tvdatafeed/",
    project_urls={
        "YouTube": "https://youtube.com/StreamAlpha?sub_confirmation=1",
        "Funding": "https://www.buymeacoffee.com/StreamAlpha",
        "Telegram Channel": "https://t.me/streamAlpha",
        "Source": "https://github.com/engsameranis-oss/tvdatafeed/",
        "Tracker": "https://github.com/StreamAlpha/tvdatafeed/issues",
    },
    license="MIT License",
    author="@StreamAlpha",
    author_email="",
    description="TradingView historical data downloader",
    long_description_content_type="text/markdown",
    long_description=long_description,
    install_requires=[
        "setuptools",
        "pandas>=1.3",
        "websocket-client>=0.57",
        "requests>=2.20",
    ],
)
