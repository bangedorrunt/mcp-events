import { randomBytes } from "node:crypto"
import { chmod, mkdir, open, readFile, rename, rm } from "node:fs/promises"
import { dirname, join } from "node:path"

export class SecretStore {
  constructor(private readonly root: string) {}

  private path(key: string) {
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(key)) throw new Error("Invalid secret key")
    return join(this.root, `${key}.json`)
  }

  async read(key: string): Promise<unknown | undefined> {
    try {
      return JSON.parse(await readFile(this.path(key), "utf8")) as unknown
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined
      throw error
    }
  }

  async write(key: string, value: unknown): Promise<void> {
    const target = this.path(key)
    const temporary = join(dirname(target), `.${key}.${randomBytes(8).toString("hex")}.tmp`)
    await mkdir(this.root, { recursive: true, mode: 0o700 })
    await chmod(this.root, 0o700)
    const handle = await open(temporary, "wx", 0o600)
    try {
      await handle.writeFile(`${JSON.stringify(value)}\n`, "utf8")
      await handle.sync()
    } finally {
      await handle.close()
    }
    await rename(temporary, target)
    await chmod(target, 0o600)
    if (process.platform !== "win32") {
      const directory = await open(this.root, "r")
      try {
        await directory.sync()
      } finally {
        await directory.close()
      }
    }
  }

  async remove(key: string): Promise<void> {
    await rm(this.path(key), { force: true })
  }
}

