import { useState } from "react";
import { fireEvent, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { axe } from "vitest-axe";
import { renderWithIntl } from "@/lib/i18n/testing";
import { LeaveFormButton, ShellDialog } from "./ShellDialog";

function Example({ onClose, onLeave, ...dialog }: { onClose: () => void; onLeave?: () => void; discardable?: boolean }) {
  const [saves, setSaves] = useState(0);
  return (
    <ShellDialog
      open
      onClose={onClose}
      title="Tambah rekening"
      width={480}
      closeLabel="Tutup"
      savePoint={String(saves)}
      {...dialog}
      footer={
        <>
          {onLeave && <LeaveFormButton onLeave={onLeave}>Kembali ke daftar</LeaveFormButton>}
          <button type="button" onClick={onClose}>Batal</button>
          <button type="button" onClick={() => setSaves((count) => count + 1)}>Simpan</button>
        </>
      }
    >
      <label>Nama <input defaultValue="BCA" /></label>
      <label>Cari <input type="search" /></label>
    </ShellDialog>
  );
}

function setup(props: Partial<Parameters<typeof Example>[0]> = {}) {
  const onClose = vi.fn();
  renderWithIntl(<Example onClose={onClose} {...props} />);
  return { onClose, user: userEvent.setup(), dialog: screen.getByRole("dialog", { name: "Tambah rekening" }), name: screen.getByRole("textbox", { name: "Nama" }) };
}
/** The browser turns Esc into the dialog's `cancel` event; jsdom does not. */
const pressEscape = () => fireEvent(screen.getByRole("dialog", { name: "Tambah rekening" }), new Event("cancel", { cancelable: true }));
const question = () => screen.queryByRole("alertdialog", { name: "Buang isian ini?" });

describe("closing a form", () => {
  it("closes at once when nothing was changed, and when a change was undone", async () => {
    const { onClose, user, name } = setup();
    await user.type(name, "x{Backspace}");
    pressEscape();
    expect(question()).not.toBeInTheDocument();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("asks on a tap outside, and Lanjut isi returns to the field with its value", async () => {
    const { onClose, user, dialog, name } = setup();
    await user.type(name, " Utama");
    await user.click(dialog);
    expect(question()).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Lanjut isi" })).toHaveFocus();
    expect((await axe(dialog)).violations).toHaveLength(0);
    await user.click(screen.getByRole("button", { name: "Lanjut isi" }));
    expect(name).toHaveFocus();
    expect(name).toHaveValue("BCA Utama");
    expect(onClose).not.toHaveBeenCalled();
  });

  it("asks on Esc and on the close button; Buang closes", async () => {
    const { onClose, user, name } = setup();
    await user.type(name, " Utama");
    pressEscape();
    expect(question()).toBeInTheDocument();
    pressEscape();
    expect(question()).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Tutup" }));
    await user.click(screen.getByRole("button", { name: "Buang" }));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("closes at once with Batal", async () => {
    const { onClose, user, name } = setup();
    await user.type(name, " Utama");
    await user.click(screen.getByRole("button", { name: "Batal" }));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("stays open when a press starts inside and ends outside", async () => {
    const { onClose, dialog, name } = setup();
    fireEvent.pointerDown(name);
    fireEvent.click(dialog);
    expect(onClose).not.toHaveBeenCalled();
    expect(question()).not.toBeInTheDocument();
  });

  it("does not ask for a search", async () => {
    const { onClose, user } = setup();
    await user.type(screen.getByRole("searchbox", { name: "Cari" }), "jago");
    pressEscape();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("does not ask for values that were saved while the form stayed open", async () => {
    const { onClose, user, name } = setup();
    await user.type(name, " Utama");
    await user.click(screen.getByRole("button", { name: "Simpan" }));
    pressEscape();
    expect(question()).not.toBeInTheDocument();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("closes a discardable dialog without asking", async () => {
    const { onClose, user, name } = setup({ discardable: true });
    await user.type(name, " Utama");
    pressEscape();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("asks before a step that drops the form", async () => {
    const onLeave = vi.fn();
    const { onClose, user, name } = setup({ onLeave });
    await user.type(name, " Utama");
    await user.click(screen.getByRole("button", { name: "Kembali ke daftar" }));
    expect(onLeave).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Buang" }));
    expect(onLeave).toHaveBeenCalledOnce();
    expect(onClose).not.toHaveBeenCalled();
  });
});
