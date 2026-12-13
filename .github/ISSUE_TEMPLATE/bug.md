---
name: Bug report
about: Describe a problem and how to reproduce it.
---

For security problems, follow [the security policy](https://github.com/JoelShajan/kaflag/security/policy).
Remove credentials, broker addresses, customer data and private identifiers.

## Environment

Include the output of `kaflag -version`, the Kafka version, group protocol,
operating system and installation method.

## Steps to reproduce

Include the smallest configuration that reproduces the problem.

## Expected result

For lag discrepancies, include the committed offset, partition end offset,
poll interval and measurement times if available.

## Actual result

Include the relevant metric samples or a short log excerpt.
