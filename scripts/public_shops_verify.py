"""Run Shop and verification-code tests in disposable socket-only instances."""
import argparse
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import subprocess
import tempfile
import time

from public_shops import build, seed_sql

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def server(command, path, env):
    with subprocess.Popen(command, cwd=path.parent, env=env, stdout=subprocess.DEVNULL) as child:
        try:
            for _ in range(600):
                if child.poll() is not None:
                    raise RuntimeError(f"{command[0]} exited during startup")
                if path.is_socket():
                    yield
                    return
                time.sleep(0.1)
            raise TimeoutError(str(path))
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(30)
                except subprocess.TimeoutExpired:
                    child.kill()


def verify(work, manifest):
    mysql = Path(os.environ["MYSQL_BIN_DIR"]).resolve()
    redis = Path(os.environ["REDIS_BIN_DIR"]).resolve()
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LD_LIBRARY_PATH", "GOPATH",
                                     "GOROOT", "GOMODCACHE", "GOCACHE") if k in os.environ}
    env.update(MYSQL_TEST_LOGIN_FILE="/dev/null", GOPROXY="off", GOENV="off", GOWORK="off",
               GOFLAGS="-buildvcs=false", GOTOOLCHAIN="local", LANG="C.UTF-8")
    socket = work / "mysql.sock"
    mysqld = [mysql / "mysqld", "--no-defaults", f"--basedir={mysql.parent}", f"--datadir={work}/db",
              "--skip-networking", "--mysqlx=OFF", f"--socket={socket}", f"--pid-file={work}/mysql.pid"]
    subprocess.run([*mysqld, "--initialize-insecure"], cwd=work, env=env, check=True, timeout=180)

    def run(*args, sql=None):
        return subprocess.run(args, cwd=ROOT, env=env, check=True, input=sql, text=True,
                              stdout=subprocess.PIPE, timeout=180).stdout

    with ExitStack() as stack:
        stack.enter_context(server(mysqld, socket, env))
        for name in ("public", "shop", "auth"):
            path = work / (name + ".sock")
            stack.enter_context(server([redis / "redis-server", "--port", "0", "--unixsocket", path,
                                        "--save", "", "--appendonly", "no"], path, env))
        client = [mysql / "mysql", "--no-defaults", "--protocol=socket", f"--socket={socket}",
                  "-uroot", "-BN", "--default-character-set=utf8mb4"]
        for _ in range(100):
            ready = subprocess.run(client, env=env, text=True, input="SELECT 1;",
                                   capture_output=True, timeout=3)
            if ready.returncode == 0 and ready.stdout.strip() == "1":
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"MySQL readiness failed: {ready.stderr}")
        run(*client, sql="CREATE DATABASE hmdp_public_shops; CREATE DATABASE shop_test;")
        for database in ("hmdp_public_shops", "shop_test"):
            for migration in ("004_shop.sql", "shop/008_shop_geo_versions.sql"):
                run(*client, database, sql=(ROOT / "migrations" / migration).read_text())
        # Keep voucher tables out of the independent shop_test database.
        for name in ("001_seckill.sql", "005_voucher.sql", "010_seckill_shards.sql"):
            run(*client, "hmdp_public_shops", sql=(ROOT / "migrations" / name).read_text())
        seed = seed_sql(manifest["shops"])
        for database, expected in (("shop_test", "0"), ("hmdp_public_shops", "136"),
                                   ("hmdp_public_shops", "0")):
            count = run(*client, database, sql=seed).strip()
            if count != expected:
                raise RuntimeError(f"{database}: inserted {count}, expected {expected}")
            print(database, "inserted", count, flush=True)
        env.update(HMDP_PUBLIC_SHOPS_FIXTURE=str(work),
                   HMDP_SHOP_TEST_DSN=f"root@unix({socket})/shop_test?parseTime=true",
                   HMDP_SHOP_TEST_REDIS_ADDR=str(work / "shop.sock"),
                   HMDP_AUTH_TEST_REDIS_ADDR=str(work / "auth.sock"))
        print(run("go", "version"), run(*client, sql="SELECT VERSION();"),
              run(redis / "redis-server", "--version"), flush=True)
        cmds = [["./internal/shop"], ["-run=^TestVerificationCodeCanOnlyBeConsumedOnce$", "./internal/user"]]
        for args in cmds:
            try:
                results = run("go", "test", "-v", "-count=1", *args)
            except subprocess.CalledProcessError as error:
                print(error.stdout)
                raise
            print(results)
            if "--- SKIP:" in results or "--- PASS:" not in results:
                raise RuntimeError("required integration tests not run")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    manifest = build(args.snapshot, args.output)
    print(manifest["attribution"], flush=True)
    with tempfile.TemporaryDirectory(prefix="sh-shop-", dir="/tmp") as directory:
        verify(Path(directory), manifest)
    print("PASS: isolated servers stopped and data removed")
