Fixed:

- **The TypeScript SDK enrols an auth factor (#3046).** `AuthFactorClient.enrollFactor` sends `subject` as `user_id`, the field the server reads. It sent it as `subject`, so the server refused every enrolment with 400.
