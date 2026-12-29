import { createRoot } from "react-dom/client";
import { useState } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { makeFunctionReference } from "andromedus/functions";
import { AndromedusProvider, SignIn, UserButton, useLiveMutation, useLiveQuery, useUser } from "andromedus/react";

const board = makeFunctionReference("relay:board");
const play = makeFunctionReference("relay:play");

function Game() {
  const { data, error, refetch } = useLiveQuery(board, {});
  const move = useLiveMutation(play);
  const [notice, setNotice] = useState("");
  const [waiting, setWaiting] = useState(false);
  if (error) return <button onClick={() => refetch()}>Reconnect to your board</button>;
  if (!data) return <p>Restoring lanterns…</p>;
  const solved = data.lights === 511;
  async function tap(cell) {
    setWaiting(true);
    setNotice("");
    try {
      if (!await move({ cell, revision: data.revision })) {
        setNotice("Another screen changed the board. Try again.");
        await refetch();
      }
    } catch {
      setNotice("Checking your last move…");
      const check = await refetch();
      setNotice(check.isError ? "Connection interrupted." : "Board refreshed. Check the lights before retrying.");
    } finally {
      setWaiting(false);
    }
  }
  return <>
    <p role="status">{solved ? "All nine lit!" : "Light all nine. A tap flips its neighbours too."}</p>
    <div className="grid">
      {Array.from({ length: 9 }, (_, i) =>
        <button key={i} aria-label={"Lantern " + (i + 1)} aria-pressed={!!(data.lights & (1 << i))}
          disabled={solved || waiting} onClick={() => tap(i)}><span/></button>)}
    </div>
    <footer><b>{data.moves} moves</b><button disabled={waiting} onClick={() => tap(-1)}>Restart</button></footer>
    <p role="status">{notice}</p>
  </>;
}

function Account() {
  const { user, isLoading } = useUser();
  if (isLoading) return <p>Checking session…</p>;
  if (!user || user.isAnonymous) return <SignIn title="Sign in to keep your board" allowGuest={false}/>;
  return <><Game/><UserButton/></>;
}

createRoot(document.getElementById("app")).render(
  <QueryClientProvider client={new QueryClient()}>
    <AndromedusProvider url="https://api.andromedus.dev" project={GAME_PROJECT}
      publishableKey={GAME_PUBLIC_KEY} auth="managed" authOrigin="https://andromedus.dev">
      <Account/>
    </AndromedusProvider>
  </QueryClientProvider>
);
