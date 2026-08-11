# Implementación de un sistema de procesamiento de datos en streaming

El equipo de datos de una compañía fintech necesita un sistema que procese en tiempo real los datos de transacciones financieras. El sistema debe ser capaz de manejar grandes volúmenes de datos, filtrar transacciones sospechosas de fraude y generar alertas en tiempo real. El procesamiento debe ser eficiente y escalable para manejar picos de tráfico.

## Informacion General

| Campo | Valor |
|-------|-------|
| **Tema** | Procesamiento de datos en Streaming |
| **Nivel** | advanced-l3 |
| **Tipo** | practical |
| **Tiempo estimado** | 4-6 horas |

## Fases del Reto

### Fase 0: Configuración del Proyecto

**Objetivo:** Obtener el proyecto base funcional enviando el Código Base a un asistente de IA, que lo analizará, corregirá errores y generará un ZIP listo para usar.

**Tiempo estimado:** 15-30 minutos

**Instrucciones:**

- Asegúrate de tener instalado para ejecutar el proyecto: Python 3.10+, pip, VS Code o similar.
- Copia todo el contenido del campo **Código Base** de este reto — incluyendo el texto de instrucciones que aparece al inicio.
- Abre un asistente de IA (Claude en claude.ai, ChatGPT o Gemini — se recomienda Claude), pega el contenido copiado en el chat y envíalo.
- El asistente analizará los archivos, corregirá errores y generará un archivo ZIP descargable. Descárgalo y extráelo en la carpeta donde quieras trabajar.
- Ejecuta `pip install -r requirements.txt` y luego arranca el proyecto. Si no hay errores, estás listo.

**Entregable:** El proyecto compila/arranca sin errores.

<details>
<summary>Pistas de conocimiento</summary>

- Copia el Código Base completo incluyendo el texto de instrucciones al inicio — esas instrucciones le indican al asistente exactamente qué hacer con los archivos.
- Si el asistente no genera el ZIP automáticamente al terminar el análisis, escríbele: "genera el ZIP ahora".
- Si el proyecto tiene errores al arrancar, comparte el mensaje de error con el mismo asistente para que lo corrija.

</details>

### Fase 1: Diseño del sistema de streaming

**Objetivo:** Definir la arquitectura del sistema de streaming y sus componentes.

**Tiempo estimado:** 1 hora

**Instrucciones:**

- Identifica los componentes clave del sistema de streaming.
- Define las reglas de negocio para el procesamiento de transacciones.
- Considera la escalabilidad y la eficiencia del sistema.

**Entregable:** Diagrama de la arquitectura del sistema de streaming y descripción de los componentes.

<details>
<summary>Pistas de conocimiento</summary>

- Piensa en cómo manejarás la ingesta de datos en tiempo real.
- Considera la latencia aceptable para el procesamiento de transacciones.

</details>

### Fase 2: Implementación del procesamiento de transacciones

**Objetivo:** Implementar el procesamiento de transacciones en tiempo real.

**Tiempo estimado:** 2 horas

**Instrucciones:**

- Desarrolla el componente que ingiere y procesa las transacciones en tiempo real.
- Aplica las reglas de negocio definidas en la fase anterior.
- Maneja los errores y excepciones que puedan ocurrir durante el procesamiento.

**Entregable:** Componente de procesamiento de transacciones en tiempo real funcionando.

<details>
<summary>Pistas de conocimiento</summary>

- Considera cómo manejarás las transacciones sospechosas de fraude.
- Piensa en cómo optimizarás el procesamiento para minimizar la latencia.

</details>

### Fase 3: Generación de alertas en tiempo real

**Objetivo:** Implementar la generación de alertas en tiempo real para transacciones sospechosas de fraude.

**Tiempo estimado:** 1 hora

**Instrucciones:**

- Desarrolla el componente que genera alertas en tiempo real para transacciones sospechosas de fraude.
- Integra este componente con el sistema de streaming.
- Asegura que las alertas sean generadas de manera eficiente y escalable.

**Entregable:** Componente de generación de alertas en tiempo real funcionando.

<details>
<summary>Pistas de conocimiento</summary>

- Considera cómo manejarás la latencia en la generación de alertas.
- Piensa en cómo asegurarás que las alertas sean generadas de manera escalable.

</details>

## Dimensiones Evaluadas

- **queEs**: ¿Qué es un sistema de streaming y cuáles son sus componentes clave?
- **paraQueSirve**: ¿Para qué sirve el procesamiento de datos en streaming en el contexto de una fintech?
- **comoSeUsa**: ¿Cómo se usa un sistema de streaming para procesar transacciones financieras en tiempo real?
- **erroresComunes**: ¿Cuáles son los errores comunes al implementar un sistema de streaming y cómo se pueden evitar?
- **queDecisionesImplica**: ¿Qué decisiones implica el diseño de un sistema de streaming para procesar transacciones financieras en tiempo real?

## Criterios de Evaluacion

- Definir la arquitectura del sistema de streaming y sus componentes.
- Implementar el procesamiento de transacciones en tiempo real.
- Generar alertas en tiempo real para transacciones sospechosas de fraude.
- Asegurar que el sistema sea escalable y eficiente.

---

*Reto generado automaticamente por Challenge Generator - Pragma*
