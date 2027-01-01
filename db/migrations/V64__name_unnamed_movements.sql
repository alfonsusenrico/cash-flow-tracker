-- Moves recorded in the form without a name were stored as "Internal Movement" (name-hand-made-moves D3).
-- Name them by their destination, as the form, notifications and typed entries now do. Only that stored
-- placeholder is replaced; running it again changes nothing.
UPDATE transactions leg
SET name = LEFT(
        CASE owner.language WHEN 'id' THEN 'Pindah saldo ke ' ELSE 'Transfer to ' END
        || CASE WHEN parent.name IS NULL THEN '' ELSE parent.name || ' · ' END
        || destination.name, 160),
    updated_at = NOW()
FROM transactions inbound
JOIN users owner ON owner.id = inbound.user_id
JOIN accounts destination ON destination.id = inbound.account_id AND destination.user_id = inbound.user_id
LEFT JOIN accounts parent ON parent.id = destination.parent_id AND parent.user_id = destination.user_id
WHERE leg.source = 'movement' AND leg.name = 'Internal Movement'
  AND inbound.user_id = leg.user_id AND inbound.movement_id = leg.movement_id
  AND inbound.movement_role = 'inbound';
