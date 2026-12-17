# Validace identifikátorů

`GET /validate` vyžaduje parametry `type` a `value`. Typ se zadává
malými písmeny a hodnota jako text, aby se zachovaly úvodní nuly.

```sh
curl -G 'http://localhost:8000/validate' --data-urlencode 'type=ico' --data-urlencode 'value=300535'
```

Endpoint ověřuje zápis a u vybraných typů i kontrolní číslici. Existenci
kódu v datech služby lze ověřit přesným vyhledáním pomocí `/search`
s parametrem `fuzzy=false`.

## Význam odpovědi

| Pole | Význam |
| --- | --- |
| `type`, `input_value` | Zadaný typ a původní hodnota. |
| `format_valid` | Zápis po oříznutí okrajů odpovídá formátu daného typu. |
| `accepted` | Zápis je přijatelný přímo nebo po povolené úpravě. |
| `checksum_valid` | Výsledek kontroly číslice. Hodnota `null` znamená, že kontrola neproběhla. |
| `valid` | Zápis je přijatelný a případná kontrola číslice vyšla. |
| `errors` | Seznam chyb s kódem a popisem. |

Zkrácené IČO `300535` se pro kontrolu doplní zleva na `00300535`.
Odpověď uvádí `format_valid: false`, `accepted: true`,
`checksum_valid: true` a `valid: true`. Kód `invalid_format` označuje
nepřijatelný zápis a `invalid_checksum` chybnou kontrolní číslici.
Výsledek kontroly má HTTP `200` i při `valid: false`. Nepodporovaný typ
nebo chybějící parametr vrací HTTP `422`.

## Pravidla zápisu

U všech typů se oříznou bílé znaky na okrajích. U písmenných kódů lze
použít velká i malá písmena. Tabulka uvádí, kdy lze přijmout také zápis
mimo uvedený formát.

| Typ | Formát | Tolerovaný zápis |
| --- | --- | --- |
| `ico` | 8 číslic včetně úvodních nul. | Zkrácený zápis o 1–7 číslicích nebo nadbytečné úvodní nuly. |
| `csu_obec`, `ruian_obec`, `lau`, `kod_obce`, `zuj`, `momc` | 6 číslic, první je `5`. | Nadbytečné úvodní nuly. |
| `kod_ku` | 6 číslic, první je `6`, `7` nebo `9`. | Nadbytečné úvodní nuly. |
| `kod_cobce` | Kladný kód o 6 číslicích začínající `0`, `1`, `3` nebo `4`, případně o 1–5 číslicích bez úvodních nul. Například `000019` i `19`. | Další zápisy s úvodními nulami, například `019` nebo `0000019`. |
| `csu_kraj` | 4 číslice, první je `3`. | Nadbytečné úvodní nuly. |
| `csu_okres` | 5 číslic, první je `4`. | Nadbytečné úvodní nuly. |
| `ruian_kraj` | Kladné číslo o 1–3 číslicích bez úvodních nul. | Úvodní nuly. |
| `ruian_okres` | Kladné číslo o 1–4 číslicích bez úvodních nul. | Úvodní nuly. |
| `nuts3` | `CZ` a 3 číslice, např. `CZ010`. | Žádný. |
| `lau1` | `CZ`, 3 číslice a ještě jedna číslice nebo písmeno, např. `CZ020A`. | Žádný. |
| `qcode` | `Q` a kladné celé číslo bez úvodních nul. | Žádný. |
| `geonames`, `mesta_obce` | Kladné celé číslo bez úvodních nul. | Úvodní nuly. |
| `psc` | 5 číslic. Mezi třetí a čtvrtou může být jedna běžná, nezlomitelná nebo úzká nezlomitelná mezera. | Žádný. |

Kontrolní číslice se ověřuje u `ico`, kódů obce (`csu_obec`,
`ruian_obec`, `lau`, `kod_obce`), `zuj`, `momc`, `kod_cobce`, `kod_ku`,
`csu_kraj` a `csu_okres`. Přesné vyhledávání a převod používají
stejná pravidla přijatelnosti a normalizace zápisu. Kontrolní číslici
samostatně ověřuje `/validate`. Postup popisuje podkapitola 3.3.1 bakalářské
práce. Implementace je v [validace_identifikatoru.py](validace_identifikatoru.py).
