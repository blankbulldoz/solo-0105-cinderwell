#!/usr/bin/env python3
"""r004 分段写入凭证验收脚本。

以临时暂存目录启动一个真实的 cinderwell 进程，复演任务描述的完整验收链：
12 KiB 草稿双工人同偏移竞争、胜出者凭请求身份重放、标识复用被分离、
续段封存、半体断连对照、无关槽并发下载，以及 200 ms / p95 60 ms / 同进程
与最终摘要一致等硬闸门。任一断言失败以非零状态退出。

用法：
    python3 examples/accept_r004.py            # 标准验收
    python3 examples/accept_r004.py --contrast # 对照参数（键名加后缀，采样更密）
"""
import json
import sys

from client import Running
from receipt_drill import run_drill


def main():
    contrast = '--contrast' in sys.argv
    with Running() as client:
        result = run_drill(client, contrast=contrast)
    print(json.dumps({
        'acceptance': 'r004-segmented-write-receipts',
        'contrast': contrast,
        'passed': True,
        'observed': result,
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
