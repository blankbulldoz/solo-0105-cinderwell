"""Replay a bounded HTTP office workflow using synthetic intermediate bytes."""
import argparse
import json

from client import Running
import workflows


SCENES = {item: getattr(workflows, item) for item in (
    'reserve', 'append', 'seal', 'ticket', 'window', 'close', 'retire', 'batch_retire',
    'batch_conflict', 'reap',
    'publish', 'restore', 'abort', 'status', 'process', 'events', 'receipts', 'reconnect',
)}


def main():
    parser = argparse.ArgumentParser(description='复演炭槽公开工作流')
    parser.add_argument('scene', choices=SCENES)
    parser.add_argument('--contrast', action='store_true', help='启用对照工况')
    options = parser.parse_args()
    with Running() as client:
        instance = client.get('status')['instance']
        start = client.get('process')
        result = SCENES[options.scene](client, options.contrast)
        assert client.get('status')['instance'] == instance
        assert client.get('process')['pid'] == start['pid']
    print(json.dumps({'scene': options.scene, 'contrast': options.contrast,
                      'same_instance': True, 'observed': result}, ensure_ascii=False))


if __name__ == '__main__':
    main()
