import argparse
import json


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--stage', required=True,
                        choices=['freeze', 'prepare', 'history', 'marts', 'validate', 'publish'])
    parser.add_argument('--context', required=True)
    args = parser.parse_args()
    context = json.loads(args.context)
    if args.stage == 'publish':
        from publish import publish
        publish(context)
    else:
        from pipeline import execute
        execute(args.stage, context)
