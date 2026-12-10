-- Sample members for dev and test (never run in prod).
MERGE dbo.members AS t
USING (VALUES
    ('M001', N'Priya', N'Nair',  '1985-03-12', 'F', N'12 Park Ave',  N'New York',    'NY', '10016', 'GOLD'),
    ('M002', N'Arjun', N'Mehta', '1972-07-30', 'M', N'4 Elm St',     N'Brooklyn',    'NY', '11201', 'SILVER'),
    ('M003', N'Sara',  N'Lee',   '1990-11-05', 'F', N'88 Ocean Dr',  N'Los Angeles', 'CA', '90001', 'GOLD'),
    ('M004', N'David', N'Kim',   '1965-01-22', 'M', N'7 Ranch Rd',   N'Austin',      'TX', '73301', 'BRONZE'),
    ('M005', N'Meera', N'Iyer',  '2001-09-14', 'F', N'21 Lake St',   N'Dallas',      'TX', '75201', 'SILVER')
) AS s (member_id, first_name, last_name, date_of_birth, gender, address_line, city, state, zip, plan_code)
ON t.member_id = s.member_id
WHEN NOT MATCHED THEN
    INSERT (member_id, first_name, last_name, date_of_birth, gender, address_line, city, state, zip, plan_code)
    VALUES (s.member_id, s.first_name, s.last_name, s.date_of_birth, s.gender, s.address_line, s.city, s.state, s.zip, s.plan_code);
GO

-- To simulate a change the next day (exercises SCD2 in silver.members):
--   UPDATE dbo.members SET address_line = N'99 New Rd', modified_at = SYSUTCDATETIME() WHERE member_id = 'M001';
