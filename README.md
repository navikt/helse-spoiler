# Spoiler
## Beskrivelse
Følger med på vedtaksperioder i Spleis som overlapper med perioder som er lagt inn i Infotrygd, og sier fra på Slack om dem.

## Hva appen gjør

- Når Spleis melder at nye opplysninger i Infotrygd overlapper med vedtaksperioder, lagrer Spoiler overlappene.
- Spoiler varsler på Slack når overlappet gjelder en periode som er avsluttet eller ikke kan forkastes automatisk. Varselet har lenke til perioden i Speil og til personen i Spanner.
- Hver mandag morgen sender Spoiler en oppsummering av alle vedtaksperioder som fortsatt overlapper med Infotrygd.
- Når en vedtaksperiode forkastes, sletter Spoiler overlappene for den.

## Integrasjoner

- **Mottar** meldinger om overlappende Infotrygd-perioder og forkastede vedtaksperioder fra Spleis på rapiden.
- **Sender** Slack-meldinger på rapiden. Spammer poster dem på Slack.
- **Bruker** Valkey-instansen `personpseudoid` for å lage pseudonymiserte lenker til Spanner.

## Henvendelser
Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

### For NAV-ansatte
Interne henvendelser kan sendes via Slack i kanalen #sykepenger-værsågod
