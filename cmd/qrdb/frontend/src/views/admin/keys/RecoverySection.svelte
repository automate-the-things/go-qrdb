<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Recovery holders of a Shamir system barrier: they hold the recovery-key
  shares that authorize a rekey or a root-token generation when the unseal
  quorum is out of reach. Enrolment is from a CSR, as for share holders.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { UserPlus } from "@lucide/svelte";
  import { Button } from "../../../components/ui/index.ts";
  import HolderEnrolForm from "./HolderEnrolForm.svelte";
  import KeysSection from "./KeysSection.svelte";

  let { client }: { client: Client } = $props();

  let enrolling = $state(false);
</script>

<KeysSection
  title="Recovery holders"
  description="Recovery holders hold the recovery-key shares; they claim and submit from the qrdb CLI or the desktop app."
  data-testid="recovery-officers-card"
>
  <div class="flex flex-wrap items-center gap-2">
    <Button
      variant="secondary"
      size="sm"
      icon={UserPlus}
      onclick={() => (enrolling = !enrolling)}
      data-testid="toggle-register-recovery-officer-btn"
    >
      {enrolling ? "Cancel" : "Enrol recovery holder"}
    </Button>
  </div>

  {#if enrolling}
    <HolderEnrolForm
      prefix="ro"
      placeholder="recovery-officer-alice"
      filename="recovery-officer-cert.pem"
      register={(req) => client.officers.registerRecoveryOfficer(req)}
    />
  {/if}
</KeysSection>
