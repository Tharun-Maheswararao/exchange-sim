{{/* Kafka bootstrap servers inside the cluster (Strimzi's plain listener). */}}
{{- define "exsim.bootstrap" -}}
{{ .Values.kafka.name }}-kafka-bootstrap:9092
{{- end -}}

{{- define "exsim.pgUrl" -}}
jdbc:postgresql://postgres:5432/exsim
{{- end -}}

{{- define "exsim.labels" -}}
app.kubernetes.io/part-of: exchange-sim
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
Waits for the Kafka bootstrap service before a service starts. The topics themselves are
created by Strimzi's topic operator; a service that starts before they exist exits and is
restarted by Kubernetes.
*/}}
{{- define "exsim.waitForKafka" -}}
- name: wait-for-kafka
  image: {{ .Values.postgres.image }}
  command: ["bash", "-c", "until (echo > /dev/tcp/{{ .Values.kafka.name }}-kafka-bootstrap/9092) 2>/dev/null; do sleep 2; done"]
{{- end -}}

{{- define "exsim.waitForPostgres" -}}
- name: wait-for-postgres
  image: {{ .Values.postgres.image }}
  command: ["sh", "-c", "until pg_isready -h postgres -U exsim -d exsim; do sleep 2; done"]
{{- end -}}
