# Random User Data Platform

Proyecto integrador de Data Engineering para construir y comprender una plataforma de datos de extremo a extremo a partir de perfiles ficticios de [Random User](https://randomuser.me/).

## Estado actual

Implementados el extractor, el productor Kafka, el consumidor hacia MongoDB y los Compose de Kafka/Kafka UI y MongoDB/Mongo Express. Los documentos se conservan sin aplanar. Airflow, el data lake y las etapas posteriores estan pendientes.

## Ejecutar el extractor

Desde la raiz del repositorio, con [uv](https://docs.astral.sh/uv/) instalado:

```powershell
uv sync --locked
uv run randomuser-extract
```

El comando solicita diez usuarios y muestra la cantidad recibida, los campos del primero y los metadatos `info`. Guarda la respuesta en `data/raw/randomusers_<fecha-UTC>.json`, con microsegundos en el nombre para distinguir las extracciones. Esta carpeta está excluida de Git.

Para solicitar otra cantidad:

```powershell
uv run randomuser-extract --quantity 3
```

Configuracion opcional:

```powershell
Copy-Item .env.example .env
uv run --env-file .env randomuser-extract
```

`.env` permite cambiar la URL, la cantidad y el tiempo de espera. `--quantity` tiene prioridad sobre la cantidad de entorno. Tambien se puede indicar `--output data/raw/ejemplo.json`; usar la misma ruta explicita reemplaza el archivo anterior.

La funcion `extract_users()` de `src/randomuser_data_platform/api.py` devuelve un diccionario con `results`, `info` y cualquier otro campo del origen. La funcion `main()` se ocupa del comando y de guardar el archivo. La respuesta se conserva como JSON, no como una copia exacta de los bytes HTTP.

## Kafka y Kafka UI con Docker

Requisito: Docker Desktop iniciado y configurado para contenedores Linux. Ejecutar los comandos desde la raiz de este repositorio; funcionan en CMD y PowerShell.

El archivo `docker-compose.ingestion.yml` define un broker Kafka en modo KRaft (broker y controlador en el mismo nodo, sin ZooKeeper) y Kafbat Kafka UI. Las imagenes tienen versiones fijas. Solo se publican puertos en `127.0.0.1`; el laboratorio utiliza conexiones PLAINTEXT locales, sin autenticacion.

Crear la configuracion local **solo si todavia no existe `.env`**:

```cmd
copy .env.example .env
```

En PowerShell se puede usar `Copy-Item .env.example .env`. Si ya existe `.env`, agregar las variables nuevas tomando `.env.example` como referencia, sin reemplazar los valores propios. El Compose tiene valores predeterminados y lee `.env` automaticamente; las variables del extractor necesitan `uv run --env-file .env`.

### Variables de entorno

| Variable | Valor de ejemplo | Para que sirve |
| --- | --- | --- |
| `RANDOMUSER_API_URL` | `https://randomuser.me/api/1.4/` | Endpoint que consulta el extractor Python. |
| `RANDOMUSER_QUANTITY` | `10` | Usuarios por consulta; `--quantity` tiene prioridad. |
| `RANDOMUSER_TIMEOUT_SECONDS` | `30` | Tiempo de espera HTTP del extractor, en segundos. |
| `COMPOSE_PROJECT_NAME` | `randomuser-data-platform` | Prefijo de los recursos Docker. Mantenerlo para reutilizar el volumen. |
| `KAFKA_IMAGE` | `apache/kafka:4.1.2` | Imagen y version de Kafka. |
| `KAFKA_UI_IMAGE` | `ghcr.io/kafbat/kafka-ui:v1.5.1` | Imagen y version de la interfaz web. |
| `KAFKA_HOST_PORT` | `19092` | Puerto Kafka accesible desde Windows; actualiza tambien la direccion anunciada. |
| `KAFKA_UI_PORT` | `8090` | Puerto de acceso a Kafka UI desde el navegador. |
| `KAFKA_CLUSTER_ID` | `MkU3OEVBNTcwNTJENDM2Qk` | Identidad KRaft estable. No es un secreto; no cambiarla con datos existentes. |
| `KAFKA_RETENTION_HOURS` | `168` | Retencion temporal predeterminada de los mensajes, en horas; eliminacion por segmentos, no instantanea. |

### Levantar y comprobar

```cmd
docker compose -f docker-compose.ingestion.yml config --quiet
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.ingestion.yml ps
```

La primera ejecucion descarga las imagenes. Kafka pasa de `starting` a `healthy`; Kafka UI arranca despues. La interfaz Java puede tardar un poco mas en responder aunque el contenedor ya figure `Up`.

Abrir [Kafka UI](http://localhost:8090) y comprobar que el cluster `randomuser-local` aparece conectado. Si se cambia `KAFKA_UI_PORT`, usar ese puerto. Inicialmente no habra usuarios publicados: el comando extractor guarda archivos y el productor documentado a continuacion envia mensajes a Kafka.

Para verificar la API Kafka y listar topics:

```cmd
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Una lista vacia es valida en un cluster nuevo. No hay creacion automatica de topics; crear `randomusers` explicitamente con una particion y una replica antes de usar el productor.

## Publicar usuarios en Kafka

`src/randomuser_data_platform/producer.py` llama al extractor existente y publica un mensaje por usuario. Se ejecuta manualmente en Windows, sin Airflow ni programacion periodica. Su comando no guarda otra copia local del JSON.

Crear el topic una sola vez, si todavia no existe:

```cmd
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic randomusers --partitions 1 --replication-factor 1
```

Instalar las dependencias y publicar tres usuarios nuevos:

```cmd
uv sync --locked
uv run --env-file .env python -m randomuser_data_platform.producer --quantity 3
```

Variables adicionales (agregar a `.env` segun `.env.example`, preservando los valores existentes):

| Variable | Predeterminado | Uso |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | Direccion de Kafka para Python en Windows. Si se omite, deriva de `KAFKA_HOST_PORT`. Actualizarla si cambia el puerto externo. |
| `KAFKA_TOPIC` | `randomusers` | Topic previamente creado. |
| `KAFKA_DELIVERY_TIMEOUT_SECONDS` | `30` | Plazo de entrega y espera de confirmaciones, entre 1 y 300 segundos. |

Cada mensaje contiene el UUID `login.uuid` como **key** y el usuario completo como JSON UTF-8 en **value**. Los **headers** conservan `batch_id`, `event_id` (lote e indice), `extracted_at` (UTC al preparar la publicacion) y `source_info` (metadatos `info` de la API). El callback informa topic, particion y offset de cada entrega confirmada.

El productor exige todas las confirmaciones y revisa tambien los errores del callback, porque una cola vacia no implica que todos los envios fueron exitosos. Un fallo devuelve codigo de salida 1 y puede haber entregas parciales. `acks=all` y `enable.idempotence=true` protegen los reintentos internos del productor; una nueva ejecucion vuelve a consultar la API y genera un lote diferente. Todavia no se ofrece reanudacion de un lote tras reiniciar el proceso.

El cliente utiliza IPv4 (`broker.address.family=v4`) para coincidir con los puertos publicados en `127.0.0.1` por el Compose.

En Kafka UI abrir **Topics → randomusers → Messages**, leer desde el principio y comprobar los mensajes publicados. El resumen del comando devuelve el identificador del lote y las posiciones confirmadas; no imprime perfiles ni credenciales ficticias.

Para ejecutar las verificaciones locales sin conectarse a Kafka ni a la API:

```cmd
uv run python -m unittest discover -s tests -v
```

### Direcciones de conexion

| Cliente | Direccion | Motivo |
| --- | --- | --- |
| Python en Windows | `localhost:19092` | Usa el puerto publicado del listener EXTERNAL. |
| Kafka UI y futuros contenedores de la misma red | `kafka:9092` | Usan el nombre DNS del servicio y el listener INTERNAL. |
| Controlador KRaft | `kafka:9093` | Comunicacion interna de control; no se publica en Windows. |

`KAFKA_LISTENERS` define donde escucha Kafka dentro del contenedor. `KAFKA_ADVERTISED_LISTENERS` define las direcciones que informa a los clientes cuando se conectan. Por eso el puerto externo debe coincidir con el valor anunciado.

### Logs y detencion

```cmd
docker compose -f docker-compose.ingestion.yml logs --tail 100 kafka kafka-ui
docker compose -f docker-compose.ingestion.yml logs -f kafka
docker compose -f docker-compose.ingestion.yml stop
docker compose -f docker-compose.ingestion.yml down
```

`Ctrl+C` sale del seguimiento de logs. `stop` detiene los contenedores; `down` los elimina junto con la red del proyecto, conservando el volumen de datos. El volumen `kafka-data` se monta en `/var/lib/kafka/data` dentro del broker y guarda mensajes y metadatos KRaft. Puede inspeccionarse con `docker volume inspect randomuser-data-platform_kafka-data`. `down -v` elimina tambien esos datos.

Un unico broker con replicacion 1 permite aprender persistencia y consumo, pero no tiene redundancia ante la perdida de ese almacenamiento. Los heaps Java estan limitados a 512 MiB para Kafka y 256 MiB para la UI; el consumo total de los contenedores sera mayor.

Referencias de configuracion: [ejemplo oficial de Kafka](https://github.com/apache/kafka/blob/4.1.2/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml) y [documentacion de Kafbat UI](https://ui.docs.kafbat.io/configuration/configuration-file).

## MongoDB y Mongo Express

`docker-compose.storage.yml` agrega MongoDB y su interfaz web. Ambos manifiestos usan el mismo nombre de proyecto y la misma red `data_network`, por lo que los servicios se encuentran por sus nombres DNS. No hace falta crear otra red ni reiniciar Kafka.

### Configuracion

Las credenciales locales estan en `.env`, excluido de Git. `.env.example` documenta los nombres y deja las contrasenas vacias para que cada persona use sus propios valores. Para una instalacion nueva, completar esos campos antes de levantar almacenamiento. Se pueden generar claves desde PowerShell con `[guid]::NewGuid().ToString('N')` (ejecutar una vez por clave).

| Variable | Ejemplo | Uso |
| --- | --- | --- |
| `MONGO_IMAGE` | `mongo:8.0.30-noble` | Version de la imagen de MongoDB. |
| `MONGO_EXPRESS_IMAGE` | `mongo-express:1.0.2-20` | Version de la interfaz web. |
| `MONGO_HOST_PORT` | `27018` | Puerto local de MongoDB; el interno sigue siendo `27017`. |
| `MONGO_EXPRESS_PORT` | `8082` | Puerto local de la interfaz; el interno es `8081`. |
| `MONGO_ROOT_USERNAME` | `mongo_admin` | Usuario administrador de MongoDB, autenticado contra `admin`. |
| `MONGO_ROOT_PASSWORD` | Completar en `.env` | Clave del administrador. La URI interpolada requiere caracteres URL-safe; una clave hexadecimal cumple ese requisito. |
| `MONGO_EXPRESS_USERNAME` | `admin` | Usuario del login web de Mongo Express. |
| `MONGO_EXPRESS_PASSWORD` | Completar en `.env` | Clave del login web, independiente de la de MongoDB. |
| `MONGO_EXPRESS_COOKIE_SECRET` | Completar en `.env` | Secreto de firma de cookies de la interfaz. |
| `MONGO_EXPRESS_SESSION_SECRET` | Completar en `.env` | Secreto de firma de sesiones de la interfaz. |
| `MONGO_DB` | `randomuser` | Base de destino prevista para el consumidor. |
| `MONGO_COLLECTION` | `raw_users` | Coleccion de destino prevista para el consumidor. |

Esta configuracion usa el administrador para explorar el laboratorio y para el consumidor inicial. Un usuario de aplicacion con permisos limitados queda como mejora posterior. Estas variables no crean por si solas una base ni una coleccion; MongoDB las crea al escribir el primer documento.

### Validar y levantar

Usar ambos archivos en los comandos para que Compose conozca los servicios del mismo proyecto:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml config --quiet
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml up -d mongodb mongo-express
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml ps
```

El segundo comando levanta los dos servicios nuevos. Mongo Express espera hasta que MongoDB pase la comprobacion de autenticacion y salud. Abrir [Mongo Express](http://localhost:8082) e iniciar sesion con **MONGO_EXPRESS_USERNAME** y **MONGO_EXPRESS_PASSWORD** de `.env`; no usar la clave de MongoDB en ese login.

Al principio se veran las bases internas disponibles; `randomuser.raw_users` aparece al ejecutar el consumidor e insertar los primeros documentos. Los usuarios publicados en Kafka solo se copian mientras el consumidor esta ejecutandose.

| Origen de la conexion | Direccion de MongoDB |
| --- | --- |
| Python en Windows | `localhost:27018` |
| Mongo Express y contenedores de la misma red | `mongodb:27017` |

En ambos casos la autenticacion del administrador usa `authSource=admin`. Los puertos publicados solo aceptan conexiones locales en `127.0.0.1`.

### Consumir Kafka hacia MongoDB

`src/randomuser_data_platform/consumer.py` lee mensajes del topic `KAFKA_TOPIC`, guarda cada evento y confirma su offset individual de forma sincrona. Se ejecuta en Windows, con `MONGO_HOST=localhost` y el puerto `MONGO_HOST_PORT` de `.env`. Para este laboratorio utiliza las credenciales administrativas existentes, sin imprimirlas. `KAFKA_CONSUMER_GROUP` identifica al grupo persistente (por defecto `randomuser-mongo-v1`).

```cmd
uv sync --locked
uv run --env-file .env python -m randomuser_data_platform.consumer --max-messages 3
```

El grupo nuevo comienza en el mensaje mas antiguo disponible (`earliest`). Un grupo que ya confirmo offsets continua desde su posicion; `earliest` no reinicia un grupo existente. El comando sale al alcanzar `--max-messages` o tras 10 segundos sin mensajes. El resumen distingue `processed`, `inserted` y `already_present`.

Para esperar mensajes continuamente, hasta `Ctrl+C`:

```cmd
uv run --env-file .env python -m randomuser_data_platform.consumer --idle-timeout 0
```

El consumidor crea `randomuser.raw_users` e indices sobre `metadata.ingested_at` y `metadata.batch_id`. Cada documento incluye `_id` (header `event_id`), `payload` intacto y `metadata`: lote, origen, metadatos `info`, fechas UTC, conteo de campos de primer nivel, topic, particion, offset y key. `field_count` cuenta campos principales del usuario; no cuenta recursivamente objetos anidados. La auditoria completa de evolucion de esquemas queda para una etapa posterior.

La escritura usa `$setOnInsert` y `upsert=True`, con confirmacion y journal (`w=1, j=true`). El indice unico `_id` impide duplicar una reentrega y conserva la fecha original de ingesta. Solo despues de una escritura reconocida se confirma `offset+1` de ese mensaje en Kafka. Si falla MongoDB, un header obligatorio o el commit, se detiene el proceso: no se salta el evento para confirmar mensajes posteriores. Kafka tiene desactivadas tanto la confirmacion como el almacenamiento automaticos de offsets.

No hay una transaccion distribuida entre MongoDB y Kafka: una caida despues de escribir y antes de confirmar provoca una relectura, que la escritura idempotente absorbe. Esto no evita nuevas muestras distintas publicadas en nuevas ejecuciones del productor.

Para probar la relectura de los primeros tres eventos, usar un **grupo nuevo**:

```cmd
uv run --env-file .env python -m randomuser_data_platform.consumer --group-id prueba-relectura-1 --max-messages 3
```

Si esos eventos ya estaban guardados, el resumen mostrara `inserted: 0` y `already_present: 3`. Cada prueba desde el principio requiere un nombre de grupo nuevo; repetir el mismo grupo continua desde su offset. No cambiar el grupo habitual ni borrar documentos para probarlo.

En [Mongo Express](http://localhost:8082), abrir **randomuser → raw_users** para explorar los documentos. El consumidor no necesita consultar otra vez la API ni ejecutar el productor si ya hay mensajes retenidos en Kafka.

### Logs, persistencia y detencion

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml logs --tail 100 mongodb mongo-express
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml stop mongodb mongo-express
docker volume inspect randomuser-data-platform_mongodb-data
```

`mongodb-data` guarda los documentos en `/data/db`; `mongodb-config` conserva `/data/configdb`. Estos volumenes sobreviven a la detencion y a `down` sin `-v`. Cambiar el nombre de proyecto cambia los nombres de los volumenes utilizados.

Las variables `MONGO_INITDB_ROOT_*` se aplican solo al inicializar datos vacios: cambiar la clave en `.env` no modifica la clave de un administrador ya creado. No borrar volumenes para resolver un problema de autenticacion sin revisar primero si contienen datos.

Referencias: [imagen oficial de MongoDB](https://hub.docker.com/_/mongo) y [configuracion de Mongo Express](https://github.com/mongo-express/mongo-express-docker#configuration).

## Arquitectura prevista

API Random User → productor Python → Kafka → consumidor Python → MongoDB → Airflow → RustFS (raw → staging → master) → PostgreSQL → Power BI.

- **Kafka:** transporte de eventos y desacoplamiento entre productor y consumidor.
- **MongoDB:** conservación de documentos y metadatos de auditoría.
- **Airflow:** orquestación de las transformaciones por lotes.
- **RustFS:** almacenamiento de objetos compatible con S3 y capas del data lake.
- **PostgreSQL:** datos curados para consultas y análisis.
- **Power BI:** visualización de perfiles sintéticos y métricas de ingesta.
- **Docker Compose:** entorno local reproducible.

## Desarrollo por etapas

1. Comprender y consultar la API, conservando la respuesta original.
2. Publicar eventos en Kafka y observar su consumo.
3. Guardar documentos en MongoDB y evitar duplicados ante reentregas.
4. Incorporar auditoría de estructura y métricas de ingesta.
5. Procesar lotes hacia las capas del data lake con Airflow.
6. Cargar PostgreSQL y construir el tablero.
7. Documentar la ejecución, las decisiones y las verificaciones de recuperación e idempotencia.

## Configuración y seguridad

Las credenciales se configurarán fuera del código. Los archivos `.env`, los datos generados y los logs locales no se versionan. Cada componente incorporará su configuración de ejemplo y sus instrucciones al implementarse.

## Referencias

- [Consigna del trabajo final](https://docs.google.com/document/d/1dGZL7uKGSicEPPmuzxz9JHbxaUakzXAKLavzR9gaZ2M/edit).
- [Documentación de Random User](https://randomuser.me/documentation).
- [Código del curso del profesor Gabriel Álvarez](https://github.com/gaboalvarez/ingenieria-datos-avanzada/tree/feature/mongo), consultado como referencia educativa. Este repositorio se desarrollará por etapas con implementación y documentación propias.
