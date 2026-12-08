# Setup Guide General

## Apache Kafka para desarrolladores .NET

| Control documental | Información |
|---|---|
| Clave del curso | KAFKA_ESS |
| Versión del documento | 1.0 |
| Estado | Validada en Windows 10 Pro 22H2 y en macOS |
| Instructor responsable | Rodrigo Silva Bravo |
| Fecha de elaboración | 2026-12-07 |
| Fecha de última validación | 2026-11-30 |
| Repositorio de laboratorios | https://github.com/Netec-Mx/KAFKA_ESS_ALUMNO |
| Rama y revisión analizada | main |
| Alcance revisado | 4 capítulos, 6 prácticas (ACT-01 a ACT-06), README.md y esta guía |
| Modalidad del entorno | Virtualizado, una máquina virtual por participante |

# Objetivo

Preparar en la máquina del participante un clúster Kubernetes de un nodo creado con kind, llamado `pagos`, con
Strimzi 1.2.0, Apache Kafka 4.2.1 en modo KRaft con un único nodo que es controlador y broker, y el HTTP
Bridge de Strimzi. Junto al clúster quedan la CLI de Kafka 4.2.1, que necesita Java, y las aplicaciones
.NET 10 del curso compiladas en `apps/`. Kafka responde en `127.0.0.1:32100` y el HTTP Bridge en
`http://127.0.0.1:32180`, sin TLS ni autenticación.

El entorno está listo cuando `bash bin/levantar.sh` termina con `[OK] Entorno listo`, `bash bin/compilar.sh`
compila las tres aplicaciones y `bash practicas/ACT-01-registro-de-eventos/preparar.sh` termina con
`[OK] ACT-01 en su punto de partida`.

# Requisitos de Hardware

| Recurso | Mínimo requerido | Recomendado | Observaciones |
|---|---|---|---|
| Procesador y arquitectura | 4 núcleos | 4 núcleos | Probado en x86_64, un Intel i7-4770 de 4 núcleos y 8 hilos con Windows, y en arm64 con macOS. Las imágenes del curso se publican para amd64 y arm64 |
| Memoria RAM | 16 GB | 16 GB | En Windows, con el curso completo, el uso subió entre 8344 y 8611 MB sobre el equipo en reposo. Unos 6000 MB de eso son caché de disco de la VM de Docker. El pico del nodo kind, los procesos java y los procesos dotnet juntos fue de 2389 a 2425 MB. Un equipo con 8 GB no está probado |
| Espacio libre | 50 GB | 50 GB | Las cuatro imágenes ocupan en Docker 1,25 GB, 719 MB, 1,15 GB y 670 MB, medido en macOS, y su copia en el nodo kind ocupa espacio aparte. `apps/` ocupa 104 MB. Kafka reserva un volumen de 1 GiB. El tamaño de `tools/` y del caché de NuGet no está medido |
| Pantalla | Sin requisito fijo | Sin requisito fijo | ACT-02 y ACT-04 usan cinco ventanas de Git Bash a la vez |
| Conectividad | Acceso a internet para preparar la máquina. Durante el curso se recomienda mantenerlo. | Acceso a internet para preparar la máquina. Durante el curso se recomienda mantenerlo. | Se necesita red para instalar y para `bin/herramientas.sh` y `bin/precargar.sh`. Después `bin/levantar.sh` y `bin/compilar.sh` funcionan sin red. El arranque sin red se probó solo en macOS |
| Virtualización | Docker Desktop con WSL2 en Windows. En una máquina virtual, virtualización anidada habilitada | Docker Desktop con WSL2 en Windows. En una máquina virtual, virtualización anidada habilitada | Probado con la VM de Docker Desktop con 8 CPU y 15,59 GiB, sin `.wslconfig` |

# Sistemas Operativos Compatibles

| Sistema operativo | Edición y versión | Arquitectura | Condición de soporte o validación |
|---|---|---|---|
| Windows 10 | Pro 22H2, compilación 19045 | 64 bits, x86_64 | Validado. Instalación, scripts y corrida completa del curso probados por SSH. En la ventana de Git Bash del escritorio se probó Ctrl+C. La instalación y una práctica completa a mano en esa ventana están pendientes |
| macOS | 26.6.2 | arm64 | Validado. Corrida completa del curso en verde |

La plataforma base del curso es Windows con Docker Desktop y Git Bash. Todos los comandos se escriben en
Git Bash, también en Windows. Windows 11 no está probado.

# Software Requerido

| Componente | Edición y versión requerida | Arquitectura | Obligatorio u opcional | Fuente oficial |
|---|---|---|---|---|
| Docker Desktop | No fijada. Probada 4.96.2 con motor 29.9.2 en Windows y motor 28.5.1 en macOS | x86_64 o arm64 | Obligatorio | https://www.docker.com/products/docker-desktop/ |
| Git para Windows, con Git Bash | No fijada. Probada 2.56.0.windows.2, con bash 5.3.15 | x86_64 | Obligatorio | https://git-scm.com/download/win |
| Java, Eclipse Temurin JDK | 21. Probada 21.0.13.1+2. La CLI acepta 17 o superior | x86_64 | Obligatorio, solo para la CLI de Kafka | https://github.com/adoptium/temurin21-binaries/releases |
| SDK de .NET | 10.0.404 o un parche posterior, fijado en `global.json` | x86_64 | Obligatorio | https://builds.dotnet.microsoft.com/dotnet/Sdk/10.0.404/dotnet-sdk-10.0.404-win-x64.exe |
| kind | v0.32.0 | x86_64 | Obligatorio | https://github.com/kubernetes-sigs/kind/releases/tag/v0.32.0 |
| kubectl | v1.35.11 | x86_64 | Obligatorio | https://dl.k8s.io/release/v1.35.11/bin/windows/amd64/kubectl.exe |
| Editor de código, Visual Studio Code | No fijada | x86_64 | Obligatorio, para editar los archivos JSON y C# de las prácticas | https://code.visualstudio.com/ |

El clúster usa Kubernetes 1.34.8. Docker Desktop trae su propio kubectl v1.36.1, que se aleja dos versiones
menores del servidor y no se probó. Por eso se instala kubectl v1.35.11 y su carpeta va primero en el PATH.

# Herramientas y Dependencias

## Paquetes, frameworks y componentes adicionales

| Dependencia | Versión o restricción | Componente que la necesita | Método de instalación o habilitación |
|---|---|---|---|
| CLI de Apache Kafka | 4.2.1, archivo `kafka_2.13-4.2.1.tgz` | Envoltorios de `cli/` y scripts de las prácticas | `bash bin/herramientas.sh`, que verifica el SHA-512 y la deja en `tools/` |
| Confluent.Kafka | 2.16.0 | Productor y consumidores .NET | NuGet, fijado en `src/Directory.Packages.props`. `bash bin/precargar.sh` lo deja en el caché local |
| Microsoft.Extensions.Configuration.CommandLine y .Json | 10.0.15 | Productor y consumidores .NET | NuGet, fijado en `src/Directory.Packages.props` |
| Imagen del nodo kind | `kindest/node:v1.34.8` con digest fijo en `infra/kind/kind-config.yaml` | Clúster `pagos` | `bash bin/precargar.sh` |
| Imágenes de Strimzi | `quay.io/strimzi/operator:1.2.0`, `quay.io/strimzi/kafka:1.2.0-kafka-4.2.1`, `quay.io/strimzi/kafka-bridge:1.1.0` | Operador, Kafka y HTTP Bridge | `bash bin/precargar.sh` y `bash bin/levantar.sh`, que las copia al nodo |
| curl, tar y sha512sum o shasum | Los que trae Git Bash | `bin/herramientas.sh` | Incluidos en Git para Windows |

No se necesitan python3 ni jq.

## Licencias, cuentas y permisos

| Recurso o servicio | Licencia o suscripción | Cuenta o rol requerido | Permiso mínimo | Responsable de habilitación |
|---|---|---|---|---|
| Docker Desktop | Docker Desktop es gratuito para empresas con menos de 250 empleados y menos de 10 millones de dólares de ingresos anuales. Sobre ese umbral requiere una suscripción de pago, que debe proveer el cliente o Netec. Fuente https://docs.docker.com/subscription-billing/desktop-license/ | Cuenta de Docker con suscripción, si la empresa la requiere | Administrador local para instalar | Cliente o Netec |
| Instalación de Java y .NET | No aplica | Usuario de la máquina | Git Bash abierto como administrador | Netec |
| Clúster Kafka del curso | No aplica | Ninguna | Ninguno, el listener no usa TLS ni autenticación | No aplica |

# Instalación y Configuración

## 1. Obtener los materiales

- Repositorio autorizado: https://github.com/Netec-Mx/KAFKA_ESS_ALUMNO.git
- Revisión que se utilizará: rama `main`.
- Directorio de trabajo: la carpeta `KAFKA_ESS_ALUMNO` que crea el clonado. La ruta puede tener espacios.
- Archivos de entrada: los datos de las prácticas vienen en `datos/` y las plantillas en `practicas/`.

**Plataforma y terminal:** Windows, Git Bash.

```bash
git clone https://github.com/Netec-Mx/KAFKA_ESS_ALUMNO.git
cd KAFKA_ESS_ALUMNO
```

Todos los comandos de esta guía y de las prácticas se ejecutan desde la carpeta `KAFKA_ESS_ALUMNO`. Durante
el curso se crean `tools/`, `apps/` y archivos `mi-*` dentro de `practicas/`, que no vienen en el repositorio.

## 2. Instalar o habilitar los componentes

Docker Desktop, Git para Windows y el editor de código vienen instalados en la máquina virtual del curso.
Java, .NET, kind y kubectl se instalan con los comandos siguientes, que se probaron en Windows 10 Pro por SSH,
en una sesión de administrador.

### Java, .NET, kind y kubectl

1. Descargar los instaladores de las fuentes oficiales.
2. Verificar sus sumas de control.
3. Instalar Java y .NET, y copiar kind y kubectl a `$HOME/bin`.
4. Abrir una ventana nueva de Git Bash y comprobar las versiones.

**Plataforma y terminal:** Windows, Git Bash abierto como administrador.

```bash
# 1. Descargas, en una carpeta propia
mkdir -p "$HOME/Curso Kafka .NET/instaladores" && cd "$HOME/Curso Kafka .NET/instaladores"
MSI=OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.msi
B=https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2
curl -fsSLO "$B/$MSI"; curl -fsSLO "$B/$MSI.sha256.txt"
curl -fsSLO https://builds.dotnet.microsoft.com/dotnet/Sdk/10.0.404/dotnet-sdk-10.0.404-win-x64.exe
curl -fsSLO https://github.com/kubernetes-sigs/kind/releases/download/v0.32.0/kind-windows-amd64
curl -fsSLO https://github.com/kubernetes-sigs/kind/releases/download/v0.32.0/kind-windows-amd64.sha256sum
curl -fsSLO https://dl.k8s.io/release/v1.35.11/bin/windows/amd64/kubectl.exe
curl -fsSLO https://dl.k8s.io/release/v1.35.11/bin/windows/amd64/kubectl.exe.sha256

# 2. Verificación. Las cuatro deben decir OK
sha256sum -c "$MSI.sha256.txt"
echo "c86b0aeb8c5ce0cd6dd290fb2b10bb112302d849d05cbcbcbc0ed4e5a15f66d1376e05bc77910bf66580d6a779390ec863e2bd6e51e7e21880d587b8b30c7b08  dotnet-sdk-10.0.404-win-x64.exe" | sha512sum -c -
sha256sum -c kind-windows-amd64.sha256sum
echo "$(cat kubectl.exe.sha256)  kubectl.exe" | sha256sum -c -

# 3. Java, con JAVA_HOME y java en el PATH
MSYS_NO_PATHCONV=1 msiexec.exe /i OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.msi ADDLOCAL=FeatureMain,FeatureEnvironment,FeatureJavaHome /quiet /norestart /l*v instalar-java.log
echo $?

# 4. .NET
MSYS_NO_PATHCONV=1 ./dotnet-sdk-10.0.404-win-x64.exe /install /quiet /norestart /log instalar-dotnet.log
echo $?

# 5. kind y kubectl
mkdir -p "$HOME/bin"
cp kind-windows-amd64 "$HOME/bin/kind.exe"
cp kubectl.exe "$HOME/bin/kubectl.exe"
grep -qs 'HOME/bin' ~/.bashrc || echo 'export PATH="$HOME/bin:$PATH"' >> ~/.bashrc
```

**Resultado esperado:** las cuatro verificaciones dicen `OK` y los dos `echo $?` muestran `0`. En una ventana
nueva de Git Bash, la sección Comandos de Verificación muestra Java 21.0.13.1, .NET 10.0.404, kind v0.32.0 y
kubectl v1.35.11.

### Entorno del curso

1. `bin/herramientas.sh` descarga la CLI de Kafka en `tools/`. Necesita red.
2. `bin/precargar.sh` descarga las imágenes de Docker y los paquetes NuGet. Necesita red y se ejecuta una vez.
3. `bin/levantar.sh` crea el clúster kind `pagos` con Kafka y el HTTP Bridge.
4. `bin/compilar.sh` deja las aplicaciones en `apps/`.

Los cuatro se pueden repetir sin daño.

**Plataforma y terminal:** Windows, Git Bash, en la carpeta `KAFKA_ESS_ALUMNO`, con Docker Desktop abierto.

```bash
bash bin/herramientas.sh
bash bin/precargar.sh
bash bin/levantar.sh
bash bin/compilar.sh
```

**Resultado esperado:** estas son las últimas líneas de cada script en una corrida en Windows. `precargar.sh`
tardó 175 s, `levantar.sh` 233 s y `compilar.sh` 14 s.

```text
[OK] SHA-512 verificado
[OK] CLI de Kafka 4.2.1 lista en tools/kafka_2.13-4.2.1

[OK] Paquetes NuGet del curso en el caché local
[OK] Máquina precargada

[OK] Entorno listo en 233 s
  Bootstrap de Kafka   127.0.0.1:32100
  URL del HTTP Bridge  http://127.0.0.1:32180
  Contexto de kubectl  kind-pagos

[OK] productor compilado en apps/productor
[OK] consumidor compilado en apps/consumidor
[OK] consumidor-saldos compilado en apps/consumidor-saldos
```

## 3. Preparar archivos de configuración

| Archivo | Ruta completa o relativa a la raíz definida | Configuración necesaria | Origen |
|---|---|---|---|
| `global.json` | Raíz | SDK 10.0.404 con `rollForward` en `latestPatch` | Incluido en el repositorio |
| `kind-config.yaml` | `infra/kind/` | Imagen fija del nodo y puertos 32100, 32101 y 32180 publicados solo en 127.0.0.1 | Incluido en el repositorio |
| `Directory.Build.props` | `src/` | `NuGetAudit` en `false`, para compilar sin red | Incluido en el repositorio |
| `mi-*.json` | Carpeta de cada práctica | Configuración de los clientes que completa el participante | Se crean durante las prácticas, copiando de `plantillas/` |

No hay valores secretos que configurar.

# Variables de Entorno

| Variable | Propósito | Valor o formato esperado | Alcance | Método de configuración |
|---|---|---|---|---|
| `PATH` | Encontrar kind y kubectl de `$HOME/bin` antes que el kubectl de Docker Desktop | `$HOME/bin` al inicio | Usuario | Línea en `~/.bashrc` del paso 2 |
| `JAVA_HOME` | Carpeta de Java que usa la CLI de Kafka | Carpeta del JDK 21 | Usuario | La define el instalador de Temurin |
| `KAFKA_BOOTSTRAP` | Dirección de Kafka para los scripts de las prácticas | `127.0.0.1:32100` si no se define | Sesión | No hace falta definirla |
| `BRIDGE_URL` | Dirección del HTTP Bridge en ACT-06 | `http://127.0.0.1:32180` si no se define | Sesión | No hace falta definirla |

`MSYS_NO_PATHCONV` nunca se exporta. Solo se usa en línea, delante de un comando, como en la instalación de
Java y .NET.

**Configuración — Windows, Git Bash:**

```bash
grep -qs 'HOME/bin' ~/.bashrc || echo 'export PATH="$HOME/bin:$PATH"' >> ~/.bashrc
```

**Verificación sin exponer secretos:** los comandos de versión de la sección Comandos de Verificación, en una
ventana nueva de Git Bash.

# Configuración Base para los Laboratorios

## Parámetros comunes

| Parámetro | Valor o convención | Observaciones |
|---|---|---|
| Raíz de trabajo | Carpeta `KAFKA_ESS_ALUMNO` | Todos los comandos se ejecutan desde ella |
| Clúster kind | `pagos`, contexto `kind-pagos` | `levantar.sh` deja el contexto de kubectl que había antes |
| Namespace | `kafka` | Recurso Kafka `pagos`, KafkaNodePool `nodo` y KafkaBridge `puente` |
| Puertos | `127.0.0.1:32100` bootstrap, `127.0.0.1:32101` broker, `127.0.0.1:32180` HTTP Bridge | Deben estar libres al crear el clúster |
| Terminal | Git Bash | También en Windows |

## Estructura de carpetas

| Carpeta | Para qué sirve |
|---|---|
| `Capitulo01/` a `Capitulo04/` | Guías de las seis prácticas |
| `bin/` | Scripts generales para preparar la máquina, levantar y bajar el entorno y compilar |
| `cli/` | Envoltorios de la CLI de Kafka, con los mismos nombres que los de Apache |
| `datos/` | Archivos de datos que usan las prácticas |
| `infra/` | Manifiestos del laboratorio para kind, Strimzi, Kafka y el HTTP Bridge |
| `practicas/` | Scripts, plantillas y código de cada práctica, de ACT-01 a ACT-06 |
| `src/` | Clientes C# de productor y consumidor, con sus pruebas |
| `tools/` | CLI de Kafka. La crea `bin/herramientas.sh` |
| `apps/` | Aplicaciones compiladas. La crea `bin/compilar.sh` |

## Recursos compartidos

| Recurso | Nombre o identificador | Estructura o configuración base | Responsable de creación |
|---|---|---|---|
| Clúster Kafka | `pagos` en el namespace `kafka` | Un nodo controlador y broker, replicación interna en 1, sin creación automática de topics | `bin/levantar.sh` |
| HTTP Bridge | `puente` | Expuesto por NodePort en el puerto 32180 | `bin/levantar.sh` |

Cada participante tiene su propio clúster en su máquina, así que no comparte recursos con otros. Los topics y
grupos de cada práctica los crea esa práctica.

## Correcciones de coherencia

| Inconsistencia o dependencia omitida | Configuración unificada | Ajuste necesario en las copias de trabajo |
|---|---|---|
| El temario nombra Apache Kafka 4.2 | Kafka 4.2.1, fijado en `infra/kafka/kafka.yaml` | Ninguno |
| La CLI acepta Java 17 o superior y el curso pide Java 21 | Java 21 | Ninguno |
| Docker Desktop trae kubectl v1.36.1 | kubectl v1.35.11 en `$HOME/bin`, primero en el PATH | Línea del PATH en `~/.bashrc` |
| Docker Desktop no tiene versión fijada | Probado con 4.96.2 en Windows | Ninguno |

# Servicios Externos Requeridos

| Servicio | URL, endpoint o región | Uso | Acceso requerido |
|---|---|---|---|
| Descargas de Java, kind y kubectl | `github.com`, `dl.k8s.io` | Instalación | Salida a internet |
| Descarga del SDK de .NET | `builds.dotnet.microsoft.com` | Instalación | Salida a internet |
| CLI de Apache Kafka | `downloads.apache.org/kafka` o `archive.apache.org/dist/kafka` | `bin/herramientas.sh` | Salida a internet |
| Imágenes de contenedor | Docker Hub para `kindest/node` y `quay.io` para las de Strimzi | `bin/precargar.sh` | Salida a internet |
| Paquetes NuGet | `api.nuget.org` | `bin/precargar.sh` | Salida a internet |

## Configuración de red

| Origen | Destino | Protocolo y puerto | Sentido | Condición |
|---|---|---|---|---|
| Máquina del participante | Servicios de la tabla anterior | HTTPS 443 | Saliente | Solo durante la instalación y la precarga |
| CLI y aplicaciones .NET | Kafka en `127.0.0.1` | TCP 32100 y 32101 | Local | Puertos libres antes de crear el clúster |
| `curl` y sistema legado de ACT-06 | HTTP Bridge en `127.0.0.1` | HTTP 32180 | Local | Puerto libre antes de crear el clúster |

# Creación de Entornos / Máquinas Virtuales / Emuladores

| Elemento | Tipo o plataforma | Imagen y versión | Recursos asignados | Red o región | Persistencia |
|---|---|---|---|---|---|
| `pagos-control-plane` | Clúster kind de un nodo sobre Docker | `kindest/node:v1.34.8` | Sin límites fijados | Puertos en 127.0.0.1 | Volumen de 1 GiB para Kafka |

1. Crear el clúster con `bash bin/levantar.sh`.
2. La red y el almacenamiento salen de `infra/kind/kind-config.yaml` y de los manifiestos de `infra/`.
3. `levantar.sh` espera a que el operador, Kafka y el HTTP Bridge estén listos.
4. Si Docker se reinicia, `bash bin/levantar.sh` vuelve a iniciar el nodo detenido.
   `bash bin/bajar.sh` borra el clúster `pagos` con sus topics, eventos y offsets, y pide confirmación.

```bash
bash bin/levantar.sh
```

# Validación del Entorno

| ID | Componente o capacidad | Procedimiento | Resultado esperado | Evidencia mínima |
|---|---|---|---|---|
| V-01 | Java, .NET, kind y kubectl | Comandos de versión en una ventana nueva de Git Bash | Java 21, .NET 10.0.404, kind v0.32.0, kubectl v1.35.11 | Salida de los comandos |
| V-02 | CLI de Kafka | `bash bin/herramientas.sh` | `[OK] CLI de Kafka 4.2.1 lista en tools/kafka_2.13-4.2.1`, o `[OK] La CLI de Kafka 4.2.1 ya está en tools/kafka_2.13-4.2.1` si ya estaba | Salida del script |
| V-03 | Clúster, Kafka y HTTP Bridge | `bash bin/levantar.sh` | `[OK] Kafka pagos Ready`, `[OK] HTTP Bridge puente Ready y respondiendo` y `[OK] Entorno listo` | Salida del script |
| V-04 | Aplicaciones .NET | `bash bin/compilar.sh` | Las tres aplicaciones compiladas en `apps/` | Salida del script |
| V-05 | Conexión de la CLI con Kafka | `bash practicas/ACT-01-registro-de-eventos/preparar.sh` | `[OK] Kafka responde en 127.0.0.1:32100` y `[OK] ACT-01 en su punto de partida` | Salida del script |

**Criterio de entorno listo:** las cinco validaciones dan el resultado esperado. No hay componentes opcionales.

# Comandos de Verificación

## Java, .NET, kind y kubectl

**Plataforma y terminal:** Windows, Git Bash.  
**Directorio de ejecución:** cualquiera.  
**Prerrequisito:** ventana nueva de Git Bash después de la instalación.

```bash
java -version
dotnet --version
kind version
kubectl version --client
```

**Resultado esperado:**

```text
openjdk version "21.0.13.1" 2026-11-17 LTS
OpenJDK Runtime Environment Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS)
OpenJDK 64-Bit Server VM Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS, mixed mode, sharing)
10.0.404
kind v0.32.0 go1.26.3 windows/amd64
Client Version: v1.35.11
Kustomize Version: v5.7.1
```

**Interpretación:** las herramientas están instaladas y en el PATH. Que funcionen con el clúster se comprueba
con V-03 y V-05.

## Clúster y Kafka

**Plataforma y terminal:** Windows, Git Bash.  
**Directorio de ejecución:** carpeta `KAFKA_ESS_ALUMNO`.  
**Prerrequisito:** Docker Desktop abierto y `bash bin/levantar.sh` terminado.

```bash
kubectl --context kind-pagos version
kubectl --context kind-pagos get pods -n kafka
```

**Resultado esperado:**

```text
Client Version: v1.35.11
Kustomize Version: v5.7.1
Server Version: v1.34.8
NAME                                        READY   STATUS    RESTARTS   AGE
pagos-nodo-0                                1/1     Running   0          89s
puente-bridge-6474ddc75c-p6vgn              1/1     Running   0          54s
strimzi-cluster-operator-6b46789845-gfw9j   1/1     Running   0          2m8s
```

**Interpretación:** el clúster responde y los tres pods están en Running. Los sufijos de los nombres y la
columna AGE cambian en cada máquina. Que Kafka atienda en el puerto del curso se comprueba con V-05.

# Troubleshooting

| Síntoma | Causa probable | Comprobación | Corrección | Validación posterior |
|---|---|---|---|---|
| `Docker no responde. Inicie Docker Desktop y repita.` | Docker Desktop cerrado | Abrir Docker Desktop | Esperar a que arranque | Repetir `bash bin/levantar.sh` |
| `El puerto 32100 está ocupado` o el 32101 o el 32180 | Otro programa usa el puerto | El mensaje nombra el puerto | Liberar el puerto | Repetir `bash bin/levantar.sh` |
| `No se encontró java` | Java no instalado o ventana abierta antes de instalar | `java -version` | Instalar Java 21 y abrir una ventana nueva | `bash practicas/ACT-01-registro-de-eventos/preparar.sh` |
| `No se encontró dotnet` | SDK no instalado o ventana abierta antes de instalar | `dotnet --version` | Instalar el SDK de .NET 10 y abrir una ventana nueva | `bash bin/compilar.sh` |
| La CLI de Kafka no está en `tools/` | Falta `bin/herramientas.sh` | El mensaje indica ejecutarlo | `bash bin/herramientas.sh` | Repetir el comando |
| `precargar.sh` dice que es una falla de credenciales de Docker | El almacén de credenciales de Windows no responde | Revisar la sesión de Docker Desktop | Repetir desde una ventana de Git Bash del escritorio | `bash bin/precargar.sh` |
| `precargar.sh` dice que es una falla de red | Sin salida a internet | Revisar la conexión | Repetir con red | `bash bin/precargar.sh` |
| kubectl muestra v1.36.1 | Se usa el kubectl de Docker Desktop | `kubectl version --client` | Poner `$HOME/bin` primero en el PATH, como en el paso 2 | `kubectl version --client` |
| `Kafka no responde en 127.0.0.1:32100` | Clúster detenido, por ejemplo tras reiniciar Docker | `kind get clusters` | `bash bin/levantar.sh` | V-05 |
| Aviso en rojo sobre `~/.bash_profile` al abrir Git Bash por primera vez | Git para Windows lo crea porque existe `~/.bashrc` | Leer el aviso | Ninguna, es propio de Git para Windows | Abrir otra ventana |
| `error NU1900` al compilar sin red | Auditoría de paquetes de NuGet | Revisar `src/Directory.Build.props` | Debe tener `NuGetAudit` en `false` | `bash bin/compilar.sh` |

# Checklist Final

- [ ] La máquina es Windows con Docker Desktop y WSL2, o macOS.
- [ ] Java 21, SDK de .NET 10.0.404, kind v0.32.0 y kubectl v1.35.11 instalados.
- [ ] Repositorio clonado en la carpeta `KAFKA_ESS_ALUMNO`.
- [ ] `bash bin/herramientas.sh` y `bash bin/precargar.sh` terminados con red.
- [ ] Puertos 32100, 32101 y 32180 libres en 127.0.0.1.
- [ ] `bash bin/levantar.sh` termina con `[OK] Entorno listo`.
- [ ] `bash bin/compilar.sh` compila las tres aplicaciones.
- [ ] `bash practicas/ACT-01-registro-de-eventos/preparar.sh` termina con `[OK] ACT-01 en su punto de partida`.
- [ ] Fecha de validación registrada.

# Resumen

Cada participante tiene en su máquina Docker Desktop, Git Bash, Java 21, .NET 10, kind y kubectl, el
repositorio en `KAFKA_ESS_ALUMNO`, la CLI de Kafka en `tools/`, las imágenes precargadas, el clúster `pagos`
con Kafka en `127.0.0.1:32100` y el HTTP Bridge en `http://127.0.0.1:32180`, y las aplicaciones compiladas en
`apps/`.

## Registro de validación

| Fecha | Responsable | Plataforma o entorno probado | Resultado | Limitaciones o acciones pendientes |
|---|---|---|---|---|
| 2026-11-29 | Rodrigo Silva Bravo | Windows 10 Pro 22H2, Docker Desktop 4.96.2, por SSH | Apto | Instalación de Java, .NET, kind y kubectl y los cuatro scripts del entorno, por SSH. Falta repetir la instalación desde una ventana de Git Bash del escritorio |
| 2026-11-30 | Rodrigo Silva Bravo | Windows 10 Pro 22H2, por SSH | Apto | Corrida completa del curso en verde dos veces, en 1539 s y 1693 s |
| 2026-11-30 | Rodrigo Silva Bravo | macOS 26.6.2 arm64 | Apto | Corrida completa del curso en verde en 829 s |
| [AAAA-MM-DD] | [NOMBRE] | Máquina virtual del curso provista por Netec | [APTO / NO APTO] | Pendiente de validación por Netec con esta guía. |

## Referencias oficiales

| Documento o recurso | URL | Fecha de consulta |
|---|---|---|
| Despliegue de Strimzi 1.2.0 | https://strimzi.io/docs/operators/1.2.0/deploying | 2026-12-08 |
| HTTP Bridge de Strimzi | https://strimzi.io/docs/bridge/latest/ | 2026-12-08 |
| Apache Kafka 4.2, Quick Start | https://kafka.apache.org/42/getting-started/quickstart/ | 2026-12-08 |
| Cliente .NET de Confluent 2.16 | https://docs.confluent.io/kafka-clients/dotnet/2.16/overview.html | 2026-12-08 |
| Eclipse Temurin 21 | https://github.com/adoptium/temurin21-binaries/releases | 2026-11-29 |
| SDK de .NET 10.0.404 | https://builds.dotnet.microsoft.com/dotnet/Sdk/10.0.404/dotnet-sdk-10.0.404-win-x64.exe | 2026-11-29 |
| kind v0.32.0 | https://github.com/kubernetes-sigs/kind/releases/tag/v0.32.0 | 2026-11-29 |
| kubectl v1.35.11 | https://dl.k8s.io/release/v1.35.11/bin/windows/amd64/kubectl.exe | 2026-11-29 |
