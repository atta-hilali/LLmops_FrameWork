# Payer simulator (Person B)

Answers every claim like a payer would: per service line `PAID`, `DENIED` or
`REDUCED`, with a group code, a CARC, an optional RARC and a message. Each answer is
released 3 to 14 simulated days later, on the shared simulated clock. Scenarios
switch rules on and off on a given simulated day (cahier 4.3 and 4.4).

At the start, the rules agree exactly with Person A's claim generator: clean claims
are paid and every injected error is denied or reduced
(`tests/unit/test_payer_simulator.py::test_without_noise_the_payer_agrees_with_the_generator_truth`).

## Run it

With the stack (`make up`), in another terminal `make generate`:

```bash
make payer                 # start the service (Compose service payer-simulator)
make scenario S=S1         # switch a scenario on; the service picks it up within 1 s
make payer-status          # claims in, answers out, and the answers still waiting
make logs ARGS=payer-simulator
```

Alone, without Kafka or the stack (Person A's generator feeds it in simulated time):

```bash
python -m simulators.payer_simulator simulate --days 16 --scenario S1 --payer PAYER-B --mri
python -m simulators.payer_simulator simulate --days 16 --scenario S4 --no-noise
python -m simulators.payer_simulator simulate --days 16 --scenario S5 --payer PAYER-C
python -m simulators.payer_simulator simulate --days 16 --scenario S1 --payer PAYER-B --mri \
    --rule-date date_of_service
```

It prints claims in and answers out, the range of answer delays, and, for each
simulated day, which rule decided the lines (`--payer` keeps one payer, `--mri` only
MRI lines).

## Inputs and outputs

| | Where | Format |
|---|---|---|
| In | Kafka `claims.submitted`, consumer group `payer-simulator` | `contracts/schemas/claim.schema.json` |
| Out | Kafka `payer.responses`, key `claim_id` | `contracts/schemas/response.schema.json` |
| Out | Kafka `claims.submitted.dlq` (invalid claims, never dropped) | `contracts/schemas/dlq.schema.json` |
| Out | `truth.claim_labels`, `record_type = payer_outcome` (JSONL first, then Delta with `deltalake`, never Spark) | see below |
| State | `/data/payer/queue.sqlite`: answers waiting for their release time, and claim fingerprints | SQLite |

- `response_id` is `R-` + `claim_id`, so a resent answer is easy to recognise.
- `event_time` is the simulated time the answer is **released**, not when it was decided.
- The truth payload has, per line: status, paid amount, `rule_id`, `rule_type`,
  taxonomy `category`, the `scenario` that created the rule (or null), `noise`
  (`random_denial`, `wrong_reason` or null) and `shown_reason` (the rule type whose
  codes were sent when noise changed them). Per claim: `decided_sim_day`,
  `released_sim_day` and `active_scenarios`.

**Restart.** The Kafka offset is committed only after the answer is saved in SQLite,
and an answer is marked as sent only after Kafka confirmed it. After a crash, waiting
answers are still released on time and nothing is decided twice; an answer that was
being sent may be sent again (same `response_id`).

## Configuration

`config.yaml` (behaviour) and environment variables (connections):

| Setting | Default | Meaning |
|---|---|---|
| `seed` | 42 | Each claim's answer is seeded with `seed` + `claim_id`, so it does not depend on arrival order |
| `consumer_group` | `payer-simulator` | Kafka consumer group |
| `rule_date` | `submission_date` | Date compared with `effective_from` / `effective_until`; or `date_of_service` (S1 then ramps up slowly and S4 shows nothing in a short run) |
| `min_delay_days`, `max_delay_days` | 3, 14 | Bounds that every payer's `answer_delay_days` must respect |
| `random_denial_rate` | 0.02 | Share of claims with one line denied for no rule |
| `wrong_reason_rate` | 0.03 | Share of denied lines sent with another rule's codes |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | |
| `SIM_CLOCK_FILE`, `SIM_SECONDS_PER_DAY` | `data/sim/clock.json`, 120 | Person A's shared clock |
| `PAYER_QUEUE_DB`, `PAYER_SCENARIOS_FILE` | `data/payer/...` | Queue and list of active scenarios |
| `PAYER_TRUTH_JSONL`, `TRUTH_TABLE_URI`, `TRUTH_S3_*` | | Truth file and Delta table |

## Rules, reason codes and scenarios

- `rules/<payer>.yaml`: one file per payer of the generator (PAYER-A to PAYER-D),
  with `answer_delay_days` and its rules. Each rule has `id`, `type`,
  `effective_from`, `effective_until` (exclusive, `null` = open) and `params`.
- Rule types, in checking order (the first that fires decides the line):
  `patient_eligibility`, `filing_deadline`, `duplicate_detection`,
  `coverage_by_plan_type`, `authorization_required`, `attachment_required`,
  `coding_consistency`, `fee_schedule_cap` (the only one that reduces instead of
  denying). The first three apply to the whole claim.
- `reference/reason_codes.yaml`: for each rule type, the outcome, group code, CARC,
  RARC, taxonomy category and at least 3 wordings.
- `../scenarios/S*.yaml`: each change names a payer, a rule and `from_day`. The old
  rule ends that day and a new version (`<rule id>@<scenario>`) starts with the new
  `params`; with `remove: true` (S5) the rule just ends. S3 changes no rule: it is the
  generator's `volume_spikes` setting.

**Add a payer:** copy `rules/PAYER-A.yaml` to `rules/<PAYER-ID>.yaml` and change
`payer_id`. The payer must also exist in the generator's `config.yaml`
(a test checks that both lists match).

**Add a rule:** add an entry with a new `id` in the payer's file. A new rule type
also needs a check in `rules.py` (`CHECKS` and `RULE_ORDER`), an entry in
`reason_codes.yaml`, and a test.

**Test:** `pytest tests/unit/test_payer_simulator.py`

## Notes d'apprentissage (en français)

### Les consumer groups Kafka

- Un **consumer group** est un ensemble de consommateurs qui partagent le même `group.id`.
  Kafka répartit les **partitions** d'un topic entre les membres du groupe : chaque
  partition est lue par **un seul** membre à la fois. Avec 6 partitions sur
  `claims.submitted`, un groupe peut avoir jusqu'à 6 membres actifs ; un 7ᵉ resterait
  inactif. (Ce simulateur garde sa file d'attente dans un seul fichier SQLite : on n'en
  lance qu'**une** instance.)
- Deux groupes **différents** lisent chacun **tous** les messages, indépendamment. C'est
  pourquoi l'ingestion Spark et le simulateur de payeur lisent tous les deux
  `claims.submitted` sans se gêner : ils ont chacun leur `group.id`.
- Kafka retient, par groupe et par partition, le dernier **offset validé** (commit). Après
  un redémarrage, le groupe reprend à cet offset. Si le traitement plante après le commit,
  le message est perdu pour ce groupe ; s'il plante avant, le message est relu (livraison
  « au moins une fois »). On valide donc l'offset **après** avoir mis la réponse en file
  d'attente de façon durable.
- Quand un membre arrive ou part, Kafka fait un **rebalancing** : les partitions sont
  redistribuées et la lecture s'interrompt brièvement.
- La **clé** du message (`claim_id`) choisit la partition : tous les messages d'une même
  réclamation arrivent dans la même partition, donc dans l'ordre.

### Comment un payeur répond (spec 3.4)

- Le payeur répond à une réclamation par un **avis de paiement** (aux États-Unis, le
  fichier électronique X12 **835**, ou ERA). Il arrive **plusieurs jours** après l'envoi ;
  le simulateur tire un délai de 3 à 14 jours simulés par réclamation.
- La réponse a un statut **global** (`claim_status`, par ex. `PARTIAL`) et un statut **par
  ligne de service** : `PAID` (payée), `DENIED` (refusée, payé = 0) ou `REDUCED` (payée
  moins que le montant facturé, par ex. plafond du barème).
- Chaque ligne refusée ou réduite porte des **codes** qui expliquent pourquoi, et souvent
  un court message en texte libre. Le même motif peut être formulé de plusieurs façons,
  d'où plusieurs formulations par motif dans le simulateur.
- `event_time` est l'instant simulé où la réponse est **publiée**, pas celui où elle a été
  décidée.

### CARC, RARC et group codes

- **Group code** (2 lettres) : *qui* supporte l'ajustement.
  `CO` = obligation contractuelle (le prestataire absorbe la perte, il ne peut pas facturer
  le patient) ; `PR` = responsabilité du patient (franchise, service non couvert…) ;
  `OA` = autre ajustement ; `PI` = initié par le payeur ; `CR` = correction.
- **CARC** (*Claim Adjustment Reason Code*) : *pourquoi* le montant a été ajusté. Un seul
  par ajustement, obligatoire. Exemples : `197` autorisation préalable absente, `11`
  diagnostic incohérent avec l'acte, `29` délai de dépôt dépassé, `45` montant au-dessus du
  barème, `18` doublon.
- **RARC** (*Remittance Advice Remark Code*) : *précision* facultative qui complète le
  CARC. Exemples : `N54` information incohérente avec l'autorisation, `M76` diagnostic
  manquant ou invalide.
- On les lit ensemble : `CO-197` + `N54` = « refus contractuel, autorisation absente ou ne
  correspondant pas ». Un même CARC peut couvrir plusieurs causes réelles, ce qui rend la
  cause profonde difficile à deviner : c'est le problème que le projet cherche à résoudre.

