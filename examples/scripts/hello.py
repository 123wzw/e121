#!/usr/bin/env python3
import sys
import json

def main():
    name = sys.argv[1] if len(sys.argv) > 1 else "World"
    result = {
        "message": f"Hello, {name}!",
        "status": "success"
    }
    print(json.dumps(result, ensure_ascii=False))
    return 0

if __name__ == "__main__":
    sys.exit(main())
