import gradio as gr
from dotenv import load_dotenv
from research_manager import ResearchManager

load_dotenv(override=True)

#async def: This defines the function as a coroutine
async def run(query: str):
    #ResearchManager().run(query): This creates an instance of a class called ResearchManager and calls its run method.
    #Asynchronous Iterable. Instead of waiting for the entire research report to be finished, it processes the results as they arrive.
    async for chunk in ResearchManager().run(query):
        #yield chunk: This is used to send the chunk back to the UI as it becomes available.
        yield chunk


with gr.Blocks(theme=gr.themes.Default(primary_hue="sky")) as ui:
    gr.Markdown("# Deep Research")
    query_textbox = gr.Textbox(label="What topic would you like to research?")
    run_button = gr.Button("Run", variant="primary")
    report = gr.Markdown(label="Report")
    
    run_button.click(fn=run, inputs=query_textbox, outputs=report)
    query_textbox.submit(fn=run, inputs=query_textbox, outputs=report)

ui.launch(inbrowser=True)

