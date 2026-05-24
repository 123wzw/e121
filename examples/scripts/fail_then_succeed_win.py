#!/usr/bin/env python3
import sys
import os
import json
import tempfile

def main():
    state_file = os.path.join(tempfile.gettempdir(), "fail_state.txt")
    if os.path.exists(state_file):
        with open(state_file, "r") as f:
            count = int(f.read().strip())
    else:
        count = 0
    
    count += 1
    with open(state_file, "w") as f:
        f.write(str(count))
    
    if count <= 2:
        print(json.dumps({"error": f"Failing on purpose (attempt {count})"}), file=sys.stderr)
        return 1
    
    result = {
        "message": "Success after failures!",
        "attempts": count
    }
    print(json.dumps(result, ensure_ascii=False))
    
    if os.path.exists(state_file):
        os.remove(state_file)
    
    return 0

if __name__ == "__main__":
    sys.exit(main())
