// Public client configuration (overwritten from .env when running scripts/build.js).
// NEVER place SUPABASE_SERVICE_ROLE_KEY, JENKINS_TOKEN, GITHUB_TOKEN, or SONAR_TOKEN here.
export const SUPABASE_URL = '';
export const SUPABASE_ANON_KEY = '';
export const REQUIRE_EMAIL_OTP = true;
export const OTP_LENGTH = 6;
export const DEVOPS_METRICS_URL = 'http://localhost:9100';
