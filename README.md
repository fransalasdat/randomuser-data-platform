# Random User Data Platform

Proyecto integrador de Data Engineering para construir y comprender una plataforma de datos de extremo a extremo a partir de perfiles ficticios de [Random User](https://randomuser.me/).

## Estado actual

Repositorio inicializado. La infraestructura y los pipelines se implementarán por etapas; todavía no hay servicios ni procesos ejecutables en este proyecto.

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
