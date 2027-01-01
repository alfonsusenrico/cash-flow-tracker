## MODIFIED Requirements

### Requirement: Sectioned Settings Page
Settings SHALL be the page `/settings`, not a dialog, with eleven sections in this order: HP & perangkat, Pemetaan notifikasi, Nama pengirim, Kebiasaan and Sesi uji (group Notifikasi), Gaji & siklus, Mata uang & anggaran, Kategori and Tag (group Keuangan), then Profil and Tampilan (group Akun). Each section SHALL have its own address. From 768 px the grouped rail SHALL sit beside the section; below it, above the section. `/settings` SHALL show HP & perangkat.

#### Scenario: Section addresses
- **WHEN** a section is opened
- **THEN** its address SHALL be `/settings/perangkat`, `/settings/pemetaan`, `/settings/pengirim`, `/settings/kebiasaan`, `/settings/sesi-uji`, `/settings/gaji`, `/settings/anggaran`, `/settings/kategori`, `/settings/tag`, `/settings/profil` or `/settings/tampilan`, in the order of the rail

#### Scenario: Managing categories in Pengaturan
- **WHEN** the owner opens `/settings/kategori`
- **THEN** the categories SHALL be listed by pillar, with the income and archived ones, and SHALL be added, changed, archived and restored there exactly as in "Kelola kategori" on Analisis

#### Scenario: Choosing a section on desktop
- **GIVEN** a 1280 px wide window with the sidebar open on `/settings`
- **WHEN** the owner selects "Kebiasaan" in the rail
- **THEN** the address SHALL become `/settings/kebiasaan`, that section SHALL be shown in the 720 px form column beside the 200 px rail, 48 px apart, the rail SHALL mark it as the current page with the selection bar, and focus SHALL move to the section title

#### Scenario: Opening a section on a phone
- **GIVEN** a 390 px wide window on `/settings`
- **WHEN** the owner selects "Nama pengirim" in the rail
- **THEN** the rail SHALL stay above and the section SHALL be shown under it with its title in view, with no back link and no horizontal scroll

#### Scenario: Unknown section address
- **WHEN** the owner opens a `/settings/` address that names no section
- **THEN** the application SHALL show its not-found page instead of an empty section

#### Scenario: Existing section addresses keep working
- **WHEN** the owner opens a bookmarked `/settings/perangkat`, `/settings/profil`, `/settings/gaji`, `/settings/anggaran`, `/settings/pemetaan` or `/settings/pengirim`
- **THEN** the same section SHALL open

#### Scenario: Grouped list for assistive technology
- **WHEN** a screen reader user reaches the rail
- **THEN** it SHALL be a navigation labelled "Bagian pengaturan" ("Settings sections") whose entries are grouped in lists labelled Perangkat, Tampilan and Akun, and the current section SHALL carry `aria-current="page"`
