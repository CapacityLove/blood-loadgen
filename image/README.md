# Файл и образ без зависимостей

`image/build.sh ПАПКА [amd64|arm64…]` собирает для `linux/amd64` и `linux/arm64`:

- `loadgen-ВЕРСИЯ-linux-АРХ` — статический файл (musl);
- `loadgen-ВЕРСИЯ-linux-АРХ.oci.tar` — образ `FROM scratch`: этот файл, корневые сертификаты, пользователь 65532. Запускается с корнем только для чтения;
- `….spdx.json` — состав (SPDX 2.3);
- `loadgen-ВЕРСИЯ.SHA256SUMS`.

Нужны Blood (`tools/setup.sh`), `buildah` с `netavark`, `ca-certificates` и musl обеих архитектур. В Debian:

    dpkg --add-architecture arm64 && apt-get update
    apt-get install --no-install-recommends buildah netavark musl-dev && apt-get install musl-dev:arm64

**TLS без аудита.** Библиотека TLS в движке своя, стороннего аудита не было. То же сказано в описании образа и в составе.

## Проверка

    FILES=ПАПКА unshare -n sh -c 'ip link set lo up; python3 oracle/image/check.py ПАПКА/loadgen-ВЕРСИЯ-linux-amd64'
    LOADGEN=ПАПКА/loadgen-ВЕРСИЯ-linux-amd64 oracle/all.sh      # все сверки на этом файле

## Запуск


    podman load -i loadgen-ВЕРСИЯ-linux-amd64.oci.tar
    podman run --rm --read-only --user 65532 --network none loadgen:ВЕРСИЯ version
    podman run --rm --read-only -v ./in:/in:ro -v ./out:/out loadgen:ВЕРСИЯ run --plan /in/plan.json --summary /out/summary.json --ca-cert /in/corp-ca.pem

Папка `out` должна быть доступна на запись пользователю 65532. Без тома движок отказывается до нагрузки.

Имена разбирает musl, а не glibc. Разница одна: musl спрашивает все серверы из `resolv.conf` сразу и берёт первый ответ, glibc — по очереди. Если
серверы отвечают по-разному, задайте нужный в плане: `dns.servers`.
