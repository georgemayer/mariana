{{- define "mariana.name" -}}
mariana
{{- end -}}

{{- define "mariana.fullname" -}}
{{- printf "%s" (include "mariana.name" .) -}}
{{- end -}}

