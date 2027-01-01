# Notice: FIDO Metadata Service

**This is a draft. A lawyer reads it before the first release candidate.**

This software can use the list of authenticators that the FIDO Alliance
publishes through its FIDO Metadata Service ("the list"). The list is not part
of this software and is not shipped with it. It reaches a deployment only when
the deployment fetches it from the FIDO Alliance, or when its operator imports
a file that the operator downloaded there.

This notice is about the list and the service it comes from. It adds no
condition to the licence of this software, and the rights that licence gives
are the same with the list and without it. Whoever does not want to accept the
terms below turns the fetching off (`auth.authenticator_list.fetch: false`) and
imports no list.

## 1. The FIDO Alliance's terms

Whoever lets this software fetch the list, or imports it, uses the FIDO
Metadata Service and is bound by the FIDO Alliance's own terms:

- Metadata Usage Terms for Relying Parties or Service Providers, version
  UT-3.00 of 30 January 2020, or the version that is in force at the time:
  <https://fidoalliance.org/metadata/metadata-legal-terms/>

Those terms are an agreement between that person and FIDO Alliance, Inc. Among
other things they limit what the list may be used for, forbid passing it on,
ask for an indemnity, and name the law and the courts that apply. Where this
notice and those terms differ on the list, those terms decide.

## 2. Use of authentication results

Whoever receives an authentication service that uses the list ("the
recipient") grants the party that provides it a royalty-free, non-exclusive,
worldwide and transferable right to use the authentication results that an
authenticator creates from the recipient's input and sends to that party by a
protocol of the FIDO Alliance or by the W3C's Web Authentication.

## 3. Rights of the FIDO Alliance and of those who contribute to the list

The list and the service belong to FIDO Alliance, Inc., and each metadata
statement in the list belongs to the vendor that contributed it. Nothing here
gives a right in them, or in the names and logos of the FIDO Alliance. Nobody
may:

- remove or change a legal header in the list or in a statement;
- use the list for anything but authentication by the FIDO Alliance's
  specifications;
- copy, publish, sell or pass on the list, unless the FIDO Alliance and, for a
  statement, its vendor have agreed in writing;
- use a list whose signature does not verify.

A statement that is no longer in the latest list is to be deleted.

## 4. No warranty

The list and the service are provided "as is" and "with all faults". The FIDO
Alliance, its subsidiaries, affiliates, suppliers, licensors, members, partners
and relying parties, the vendors that contribute statements, and the authors of
this software make no promise about them, express or implied. That includes
merchantability, fitness for a particular purpose, accuracy, completeness,
quality, title and non-infringement. Whoever relies on the list does so at
their own risk.

## 5. Limited liability

None of the parties named in section 4 is liable for indirect, special,
incidental, consequential, exemplary, extra-contractual or punitive damages,
lost revenue and lost profit included, that come from the list, from the
service or from an authentication result that rests on them. Where the law does
not allow such a limit, it holds as far as the law allows.

## 6. Changes and end

The FIDO Alliance can change its terms, with a notice on its site at least 30
days before, and can end the access to its service. Whoever does not accept
changed terms stops using the service and the list before they take effect.
Sections 2 to 5 continue to hold for what was done before.
