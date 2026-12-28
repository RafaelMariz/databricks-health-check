# Databricks Environment Health Check

Script **PySpark read-only** para auditar a saúde de um ambiente Databricks (Unity Catalog).
Varre um catálogo (ou schemas específicos) e reporta, numa linha por tabela Delta, os sinais
que costumam indicar problema de layout, manutenção ou governança.

Pensado para o cenário "cheguei num workspace novo e quero um diagnóstico rápido" — mas também
serve como check recorrente do seu próprio ambiente.

> **Não escreve nada.** Usa apenas `information_schema`, `DESCRIBE` e `SHOW` — seguro para rodar
> em produção e em tabelas de terceiros.

## O que ele checa

| Função | O que entrega |
|---|---|
| `inventory()` | Censo via `information_schema.tables`: toda tabela com tipo (MANAGED/EXTERNAL/VIEW), formato e `last_altered`. |
| `governance_overview()` | Status do **Predictive Optimization** por catálogo e por schema — é automático aqui ou manual? |
| `health_report()` | Uma linha por tabela Delta cruzando: `numFiles`/`avg_file_MB` (small files), partição/clustering (layout), deletion vectors, CDF, Predictive Optimization, retenção, último OPTIMIZE e churn — com uma coluna **`flags`** de triagem automática. |

Flags possíveis: `SMALL_FILES`, `SEM_LAYOUT`, `DV_PENDENTE`, `NUNCA_OTIMIZADA`,
`PARTICIONADA(avaliar->clustering)`.

## Como usar

Cole num notebook Databricks (a variável `spark` já existe) e rode. Ajuste os parâmetros no topo:

```python
CATALOG = "workspace"
SCHEMAS = None          # None = todos os schemas; ou ["bronze", "silver"]
```

O bloco de execução no fim já produz quatro `display()`: inventário, governança, saúde completa
e **só o que precisa de atenção** (`flags != "OK"`). Para focar:

```python
rep = health_report()                         # catálogo inteiro
display(rep.filter(F.col("flags") != "OK"))   # vai direto no que dói
display(health_report(schemas=["bronze"]))    # por domínio
```

## ⚠️ Flags são indícios, não veredito — calibre ao ambiente

As flags apontam o que **parece** errado; a interpretação é sua. O exemplo mais comum é o
**falso positivo de `SMALL_FILES`**: numa tabela com `delta.targetFileSize` propositalmente baixo
(ou numa tabela pequena de laboratório/dev), arquivos de poucos MB são esperados e **não** são um
problema. Da mesma forma, `SEM_LAYOUT` só faz sentido acima de um certo tamanho, e
`PARTICIONADA` é um lembrete para avaliar liquid clustering, não um erro.

Por isso os limiares ficam no topo do script, como constantes — **ajuste-os ao padrão da casa**
antes de confiar na coluna `flags`:

```python
SMALL_FILE_MB   = 32     # arquivo médio abaixo disso + muitos arquivos = small files
MIN_FILES_FLAG  = 16     # só sinaliza small files a partir deste nº de arquivos
BIG_TABLE_MB    = 1024   # tabela "grande" que merece layout se não tiver
STALE_OPT_DAYS  = 7      # sem OPTIMIZE há mais dias que isso = atenção
```

Regra de bolso: rode uma vez, olhe as flags, **recalibre** os limiares para o que é normal no seu
ambiente, e só então trate como lista de trabalho.

## Observações de ambiente

- A system table `system.storage.predictive_optimization_operations` (histórico do PO) **não existe
  em todas as edições** (ex.: Free Edition). O script evita depender dela e usa `information_schema`
  + `DESCRIBE ... EXTENDED`.
- Em catálogos grandes, `health_report()` faz vários `DESCRIBE` por tabela (mais lento). Para uma
  primeira passada barata, use só `inventory()` + `governance_overview()`, ou filtre por schema.

## Requisitos

- Databricks com Unity Catalog (a função `spark` disponível, como em qualquer notebook).
- Tabelas Delta. Tabelas não-Delta e views são ignoradas no `health_report()`.
