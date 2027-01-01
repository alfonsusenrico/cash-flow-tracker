import { useState } from "react";
import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { renderWithIntl } from "@/lib/i18n/testing";
import { AmountInput } from "./AmountInput";

function Form({ onSubmit, onCommit, initial = "" }: { onSubmit?: (amount: string) => void; onCommit?: () => void; initial?: string }) {
  const [amount, setAmount] = useState(initial);
  return (
    <form onSubmit={(event) => { event.preventDefault(); onSubmit?.(amount); }}>
      <label htmlFor="amount">Nominal</label>
      <AmountInput id="amount" value={amount} onValue={setAmount} onCommit={onCommit} />
      <button type="button" onClick={() => setAmount("50.000")}>50rb</button>
      <button type="submit">Simpan</button>
      <output>{amount}</output>
    </form>
  );
}

const setup = (props: Parameters<typeof Form>[0] = {}) => {
  renderWithIntl(<Form {...props} />);
  return { user: userEvent.setup(), field: screen.getByRole("textbox", { name: "Nominal" }), held: () => screen.getByRole("status").textContent };
};

describe("AmountInput", () => {
  it("reads a pasted amount with cents as whole rupiah", async () => {
    const { user, field, held } = setup();
    await user.click(field);
    await user.paste("Rp 25.000,00");
    expect(held()).toBe("25.000");
    await user.tab();
    expect(field).toHaveValue("25.000");
  });

  it("reads 1,5jt while it is typed", async () => {
    const { user, field, held } = setup();
    await user.type(field, "1,5jt");
    expect(field).toHaveValue("1.500.000");
    expect(held()).toBe("1.500.000");
  });

  it("keeps an unclear amount out of the form and refuses to send it", async () => {
    const onSubmit = vi.fn();
    const { user, field, held } = setup({ onSubmit });
    await user.type(field, "1,5");
    expect(held()).toBe("");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Simpan" }));
    expect(onSubmit).not.toHaveBeenCalled();
    expect(field).toHaveValue("1,5");
    expect(field).toHaveFocus();
    expect(field).toHaveAccessibleDescription("Nominal belum jelas. Tulis misalnya 25.000 atau 1,5jt.");
    await user.type(field, "jt");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Simpan" }));
    expect(onSubmit).toHaveBeenCalledExactlyOnceWith("1.500.000");
  });

  it("says why Enter does nothing while the save button waits for an amount", async () => {
    const { user, field } = setup();
    await user.type(field, "1,5{Enter}");
    expect(screen.getByRole("alert")).toHaveTextContent("Nominal belum jelas.");
  });

  it("removes a digit as before", async () => {
    const { user, field } = setup({ initial: "1.500" });
    await user.click(field);
    await user.keyboard("{End}{Backspace}");
    expect(field).toHaveValue("150");
  });

  it("gives way to an amount the form sets itself", async () => {
    const { user, field } = setup();
    await user.type(field, "1,5");
    await user.click(screen.getByRole("button", { name: "50rb" }));
    expect(field).toHaveValue("50.000");
  });

  it("does not save an unclear amount on leaving the field", async () => {
    const onCommit = vi.fn();
    const { user, field } = setup({ onCommit });
    await user.type(field, "1,5");
    await user.tab();
    expect(onCommit).not.toHaveBeenCalled();
    expect(screen.getByRole("alert")).toBeInTheDocument();
  });
});
