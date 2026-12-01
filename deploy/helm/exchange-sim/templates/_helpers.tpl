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

{{/*
Node placement for one role (kafka, engine, edge): nodeSelector and tolerations from
.Values.placement.<role>. Empty on kind; on EKS every role has its own node group.
Usage: include "exsim.placement" (dict "root" $ "role" "engine")
*/}}
{{- define "exsim.placement" -}}
{{- with (index .root.Values.placement .role) }}
{{- with .nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
{{- end -}}

{{/* ", nodePort: N" when services are exposed as NodePorts (kind), nothing otherwise. */}}
{{- define "exsim.nodePort" -}}
{{- if eq .root.Values.serviceType "NodePort" }}, nodePort: {{ .port }}{{ end }}
{{- end -}}

{{/* storageClassName for a volume claim, when one is set (the cluster default otherwise). */}}
{{- define "exsim.storageClass" -}}
{{- with .Values.storageClass }}
storageClassName: {{ . }}
{{- end }}
{{- end -}}

{{/* Full image reference: [registry/]repository:tag. Usage: include "exsim.image" (dict "root" $ "repo" .Values.images.engine) */}}
{{- define "exsim.image" -}}
{{- with .root.Values.images.registry }}{{ . }}/{{ end }}{{ .repo }}:{{ required "images.tag is required" .root.Values.images.tag }}
{{- end -}}
