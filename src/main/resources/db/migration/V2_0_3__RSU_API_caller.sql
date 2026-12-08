-- PikaTimer v2.0: RunSignUp API caller registration
-- rsu_api_reg GET parameter + X-RSU-API-REG-SECRET header, required by RSU from Jan 1, 2027
ALTER TABLE rsuconfig ADD COLUMN IF NOT EXISTS rsuApiReg varchar;
ALTER TABLE rsuconfig ADD COLUMN IF NOT EXISTS rsuApiRegSecret varchar;
