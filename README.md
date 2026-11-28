# SimpleFastGet
一个用 Python 编写的简单多线程单脚本下载器 CLI，支持将文件分块并行下载，可设置无限并发+自适应并发+彩色 CLI 分块图 适合AWS S3提速
用法: python downloader.py <URL> <输出文件> [初始线程数] [--max-threads N] [--min-threads N]
