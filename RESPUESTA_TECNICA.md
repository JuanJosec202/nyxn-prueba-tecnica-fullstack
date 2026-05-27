# Respuesta Tecnica

## Bloque 1: Ingenieria de Datos y Optimizacion en SQL Server

### 1.1 Procesamiento de JSON masivo

La decision principal es procesar el payload de forma set-based usando `OPENJSON ... WITH (...)`, evitando cursores, `WHILE` y transformaciones fila por fila. Esto reduce CPU, context switching y tiempo total de bloqueo.

El store procedure propuesto:

- recibe un `NVARCHAR(MAX)` con el arreglo JSON de operaciones;
- genera o reutiliza un `BatchId` para trazabilidad del lote;
- parsea el payload una sola vez hacia una tabla temporal de staging;
- usa `WITH` tipado y rutas `strict` para mapear el JSON a columnas relacionales;
- valida reglas de negocio en modo set-based antes de tocar la tabla final;
- detecta duplicados dentro del mismo lote;
- crea un indice temporal despues de la carga al staging para optimizar validaciones y cruces sin penalizar el `INSERT` inicial;
- encapsula la fase de persistencia final en una transaccion atomica;
- complementa la concurrencia durante la validacion contra destino usando `UPDLOCK` y `HOLDLOCK`.

El script completo se encuentra en [sql/process_operations_json.sql](sql/process_operations_json.sql).

### 1.2 Estrategia de indexacion, aislamiento y bloqueos

Para una carga de hasta 50,000 operaciones por segundo, el mayor riesgo no es solo el volumen de escritura sino la contencion entre lecturas operacionales y escrituras concurrentes.

Mi estrategia seria:

- habilitar `READ_COMMITTED_SNAPSHOT` a nivel de base de datos para que las lecturas en `READ COMMITTED` consuman versionado y no bloqueen ni sean bloqueadas por escrituras;
- mantener las transacciones del procedimiento tan cortas como sea posible;
- mantener un clustered index estable y usar índices no clustered para las consultas operacionales frecuentes;
- crear indices no clustered orientados a patrones reales de lectura como `OperationDateUtc`, `Status`, `ExternalReference` y `CustomerId`;
- evitar sobreindexar la tabla de escritura masiva, porque cada indice adicional encarece `INSERT`;
- procesar primero a una tabla de staging y luego consolidar a la tabla final;
- en escenarios de colision por upserts, complementar con estrategias idempotentes y una llave unica de negocio;
- agregar un indice en staging sobre la clave de cruce cuando el lote sea grande y la validacion de duplicados o existencia lo justifique.

Sobre el nivel de aislamiento:

- para consultas operacionales: `READ COMMITTED` apoyado por `READ_COMMITTED_SNAPSHOT ON`;
- para la carga transaccional: mantener `READ COMMITTED` o elevar puntualmente a `SERIALIZABLE` solo si una regla de negocio lo exige realmente;
- evitar `NOLOCK` en vistas operacionales porque introduce lecturas sucias, filas fantasma y resultados inconsistentes.

Adicionalmente, si se detectan deadlocks por orden distinto de acceso a recursos, estandarizaria:

- mismo orden de escritura sobre tablas relacionadas;
- lotes controlados si el tamaño real supera la capacidad operativa;
- monitoreo con Extended Events para confirmar el grafo de deadlock antes de ajustar indices o hints.

---

## Bloque 2: Backend en .NET

### Asincronismo y concurrencia

La clase se encuentra en [backend/DataOrchestrationService.cs](backend/DataOrchestrationService.cs).

La propuesta de backend utiliza un servicio orquestador que:

- obtiene un lote de operaciones pendientes desde un repositorio;
- limita el grado de paralelismo para no saturar CPU, red o servicios externos;
- procesa cada operacion del lote con `Parallel.ForEachAsync`;
- encapsula la integracion en clientes especializados para REST y SOAP;
- acumula resultados parciales y errores de forma controlada mediante colecciones concurrentes.

Decisiones clave:

- el metodo valida `batchSize` y `maxDegreeOfParallelism` al inicio para hacer fail fast y proteger el contrato del servicio;
- `Parallel.ForEachAsync` permite paralelismo controlado sin crear mas tareas de las necesarias;
- `CancellationToken` atraviesa toda la cadena;
- el servicio registra errores de integracion con `ILogger` para no perder trazabilidad operativa ni contexto tecnico;
- `HttpClient` se consume por `IHttpClientFactory` para evitar socket exhaustion;
- el servicio orquestador no conoce detalles de autenticacion ni serializacion; esas responsabilidades se delegan a componentes especificos.

### Arquitectura de seguridad OAuth

Para la seguridad OAuth propongo un `DelegatingHandler`:

- intercepta las peticiones salientes;
- obtiene el token actual desde un `ITokenProvider`;
- inyecta el encabezado `Authorization: Bearer`;
- `GetAccessTokenAsync` reutiliza el token cacheado mientras siga vigente y ejecuta refresh cuando esta vencido o proximo a vencer;
- ante un `401`, fuerza un refresh real del token para cubrir casos de revocacion o invalidez temprana, y luego reintenta la llamada con un request clonado de forma asincrona;
- el request de reintento preserva el contenido como bytes para no asumir payload textual;
- en payloads muy pesados, el reintento debe evaluarse cuidadosamente porque clonar el contenido implica mantener una copia en memoria. En ese caso, seria preferible reconstruir el request desde el DTO original o usar una politica de idempotencia;
- protege el refresh concurrente con `SemaphoreSlim` para evitar que multiples hilos refresquen el token al mismo tiempo; esto previene un token refresh stampede bajo alta concurrencia.

En un escenario productivo con multiples instancias, el token podria almacenarse en `IMemoryCache` o en una cache distribuida, segun la topologia del despliegue y el nivel de coordinacion requerido entre nodos.

Con este enfoque:

- el codigo de negocio no queda contaminado con detalles de autenticacion;
- se respeta responsabilidad unica;
- es facil testear y reemplazar el proveedor de tokens.

### Soporte legado SOAP

Para servicios SOAP en .NET Core utilizaria:

- `WCF Web Service Reference` o `dotnet-svcutil` para generar clientes fuertemente tipados;
- contratos asincronos;
- configuracion de timeouts, quotas y compresion si el proveedor lo soporta;
- mapeo acotado entre DTOs internos y contratos SOAP para no propagar dependencias del proveedor.

Para payloads pesados, cuidaria:

- streaming o lectura eficiente cuando el contrato lo permita;
- evitar serializaciones duplicadas;
- reuso del cliente generado;
- backpressure y throttling hacia el proveedor externo.

---

## Bloque 3: Frontend en Angular

### 3.1 Optimizacion de rendimiento

Para una vista con actualizaciones frecuentes propondría:

- `ChangeDetectionStrategy.OnPush` en componentes de grilla y widgets de monitoreo;
- consumo de observables directamente en template mediante `async` pipe para evitar subscripciones manuales;
- `trackBy` en listas para impedir re-render completo;
- normalizacion del estado para actualizar solo el item afectado;
- consolidacion de eventos con operadores RxJS como `auditTime`, `throttleTime` o `bufferTime` cuando el stream sea muy agresivo;
- uso de `takeUntilDestroyed` cuando exista una subscripcion manual justificada;
- uso de Angular Signals en componentes donde aporte claridad al estado local derivado;
- virtual scroll si el volumen visible de filas es alto.

Ejemplo de enfoque:

```ts
this.vm$ = this.operationService.getOperationsStream().pipe(
  auditTime(300),
  map(operations => this.normalizeOperations(operations)),
  catchError(error => {
    this.notificationService.error('No fue posible actualizar la informacion');
    return of([]);
  })
);
```

Con un flujo de este tipo, el componente evita subscripciones manuales innecesarias, reduce la frecuencia de render y deja el manejo de errores centralizado en el pipeline reactivo.

### 3.2 Simulación de Pull Request y Azure DevOps

### Feedback técnico

Dejaria un comentario como este:

> Para este commit hay algunos cambios que se podrían mejorar ya que en este momento estás creando multiples `subscribe()` anidados dentro de un bucle, lo que hace que el flujo sea dificil de seguir, complica el manejo de errores y aumenta el riesgo de fugas de memoria. Además, cada llamada HTTP queda desacoplada de una estrategia clara de cancelación o recuperación ante fallos.
>
> Te sugiero refactorizar este flujo a un pipeline RxJS declarativo usando operadores como `switchMap`, `mergeMap` o `forkJoin`, dependiendo de si necesitas cancelar, paralelizar o esperar todas las respuestas. También sería importante centralizar `catchError` para que la UI pueda reaccionar con mensajes controlados o estados parciales, en lugar de fallar silenciosamente.
>
> 


## Branch Policies y buenas practicas en Azure DevOps

Para evitar que este tipo de problemas lleguen a `main` o `release`, configuraría:

1. Pull request obligatorio para ramas protegidas.
2. Minimo de revisores obligatorios.
3. Build validation obligatoria.
4. Ejecucion automatica de pruebas unitarias.
5. Ejecución de lint y formateo.
6. Análisis estático con reglas de calidad.
7. Politica de cobertura mínima.
8. Bloqueo de pushes directos a ramas principales.
9. Convención de ramas y commits trazables al ítem de trabajo.

### Pipeline recomendado

En el pipeline del PR incluiria como mínimo:

- instalación limpia de dependencias
- `ng lint`
- `ng test --watch=false --browsers=ChromeHeadless`
- build de producción
- publicación de resultados de pruebas y cobertura

### Buenas practicas adicionales

- checklist de PR con items de performance, errores, accesibilidad y manejo de estados
- templates de PR para obligar a describir impacto tecnico
- ownership por dominio funcional cuando ciertos modulos sean críticos

---


