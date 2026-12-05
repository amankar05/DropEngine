INSERT INTO events (id, slug, name, venue, event_type, starts_at, is_demo_isolated, is_active)
VALUES
    (
        '11111111-1111-1111-1111-111111111111',
        'arena-tour-opening-night',
        'DropEngine Arena Tour — Opening Night',
        'Metropolis Main Hall',
        'CONCERT',
        clock_timestamp() + INTERVAL '14 days',
        FALSE,
        TRUE
    ),
    (
        '22222222-2222-2222-2222-222222222222',
        'single-seat-drop',
        'VIP Backstage Pass — Single-Seat Concurrency Drop',
        'Studio Vault (1 Seat)',
        'SINGLE_SEAT_DEMO',
        clock_timestamp() + INTERVAL '7 days',
        FALSE,
        TRUE
    );

-- Seed 48 concert seats (6 rows A-F x 8 seats)
INSERT INTO event_seats (id, event_id, row_label, seat_number, seat_code, section, price_cents, status)
SELECT
    md5('11111111-1111-1111-1111-111111111111:' || r.row_label || s.seat_num)::uuid,
    '11111111-1111-1111-1111-111111111111',
    r.row_label,
    s.seat_num,
    r.row_label || s.seat_num,
    r.section,
    r.price_cents,
    'AVAILABLE'
FROM (
    VALUES
        ('A', 'VIP Floor', 18000),
        ('B', 'VIP Floor', 18000),
        ('C', 'Lower Bowl', 13500),
        ('D', 'Lower Bowl', 13500),
        ('E', 'Balcony', 9500),
        ('F', 'Balcony', 9500)
) AS r(row_label, section, price_cents)
CROSS JOIN generate_series(1, 8) AS s(seat_num);

-- Seed 1 seat for the single-seat concurrency demo event
INSERT INTO event_seats (id, event_id, row_label, seat_number, seat_code, section, price_cents, status)
VALUES (
    '33333333-3333-3333-3333-333333333331',
    '22222222-2222-2222-2222-222222222222',
    'A',
    1,
    'A1',
    'Backstage Vault',
    25000,
    'AVAILABLE'
);
