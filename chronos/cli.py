import argparse
import httpx
import sys

def main():
    parser = argparse.ArgumentParser(description="ChronosDB Terminal CLI Client")
    parser.add_argument("--gateway", default="http://localhost:8000", help="Gateway URL")
    subparsers = parser.add_subparsers(dest="command")

    get_parser = subparsers.add_parser("get", help="Get key")
    get_parser.add_argument("key")

    put_parser = subparsers.add_parser("put", help="Put key value")
    put_parser.add_argument("key")
    put_parser.add_argument("value")

    del_parser = subparsers.add_parser("delete", help="Delete key")
    del_parser.add_argument("key")

    subparsers.add_parser("status", help="Get cluster status")

    args = parser.parse_args()

    client = httpx.Client(base_url=args.gateway, timeout=5.0)

    try:
        if args.command == "get":
            resp = client.get(f"/kv/{args.key}")
            print(resp.json())
        elif args.command == "put":
            resp = client.put(f"/kv/{args.key}", json={"value": args.value})
            print(resp.json())
        elif args.command == "delete":
            resp = client.delete(f"/kv/{args.key}")
            print(resp.json())
        elif args.command == "status":
            resp = client.get("/cluster/status")
            print(resp.json())
        else:
            parser.print_help()
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
