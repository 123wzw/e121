#!/usr/bin/env python3
import sys
import json

def main():
    if len(sys.argv) < 3:
        print(json.dumps({"error": "Usage: calc.py <operation> <a> <b>"}))
        return 1
    
    operation = sys.argv[1]
    try:
        a = float(sys.argv[2])
        b = float(sys.argv[3]) if len(sys.argv) > 3 else 0
        
        if operation == "add":
            result = a + b
        elif operation == "sub":
            result = a - b
        elif operation == "mul":
            result = a * b
        elif operation == "div":
            result = a / b if b != 0 else float('inf')
        else:
            print(json.dumps({"error": f"Unknown operation: {operation}"}))
            return 1
        
        print(json.dumps({
            "operation": operation,
            "a": a,
            "b": b,
            "result": result
        }))
        return 0
    except Exception as e:
        print(json.dumps({"error": str(e)}))
        return 1

if __name__ == "__main__":
    sys.exit(main())
