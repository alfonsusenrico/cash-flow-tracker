# Spec Delta: companion-releases

## ADDED Requirements

### Requirement: Signing Keystores Stay Untracked
The repository SHALL ignore Android signing keystores (`*.jks`, `*.keystore`) and their property files (`key.properties`, `keystore.properties`) in every directory. The release workflow SHALL keep materialising its keystore outside the repository.

#### Scenario: Keystore saved in the repository
- **WHEN** a keystore file is placed in the repository root or any directory
- **THEN** `git status` SHALL NOT list it
